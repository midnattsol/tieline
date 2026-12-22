//! Protocol negotiation, authentication and request routing.
use super::*;

// Include repeated IDs, topic names, sequence, epoch, receipt and response framing.
pub(super) const ENVELOPE: usize = 2048;
// Keep at least 2 KiB for the payload in addition to the event/response reserve.
const MIN_FRAME: usize = ENVELOPE + 2048;

impl Runtime {
    fn hello(&self, params: &Value, max_line: usize) -> Response {
        let mut supported = vec![
            "grants", "replay", "queue", "capsule", "context", "trace", "leases", "handoff", "wait",
        ];
        if self.history == 0 {
            supported.retain(|name| *name != "replay");
        } else {
            supported.push("wake");
        }
        #[cfg(feature = "persistence")]
        if self.store.is_some() {
            supported.push("persistence");
        }
        if !params["versions"]
            .as_array()
            .is_some_and(|a| a.iter().any(|v| v == "tieline/1"))
            || params.get("require").is_some_and(|v| {
                !v.as_array().is_some_and(|a| {
                    a.iter()
                        .all(|v| v.as_str().is_some_and(|s| supported.contains(&s)))
                })
            })
        {
            return invalid("no compatible protocol or capability");
        }
        Response::ok(
            json!({"protocol":"tieline/1","capabilities":supported,"max_line_bytes":max_line,"history":self.history}),
        )
    }

    fn authorize_inbox(&self, auth: Arc<impl Authorizer>) {
        self.bus.set_subscribe_auth(move |req, peer| {
            let who = auth
                .resolve(req.token.as_deref(), peer)
                .filter(Identity::is_valid)
                .ok_or("invalid identity")?;
            if req.params["topics"] != json!([who.inbox()])
                && req.params["topics"] != json!([who.inbox(), who.changes()])
            {
                return Err("expected own inbox and optional session changes".into());
            }
            Ok(())
        });
    }

    pub(super) fn serve(
        mut self,
        config: ServerConfig,
        resolve: impl Authorizer,
        recheck_wait: bool,
    ) -> Result<Server, TransportError> {
        let resolve = Arc::new(resolve);
        self.authorize_inbox(resolve.clone());
        let max_line = config.max_line_bytes.max(1024);
        self.frame_bytes = max_line;
        let runtime = Arc::new(self);
        let config = config.with_event_bus(runtime.bus.clone());
        if max_line < MIN_FRAME {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("coordination requires at least {MIN_FRAME} frame bytes"),
            )
            .into());
        }
        let catalog = manifest::Catalog::new(config.capabilities(), runtime.history > 0, max_line)?;
        let timer = runtime.start_timer()?;
        let owner = runtime.clone();
        #[cfg(all(unix, feature = "persistence"))]
        if let Some(store) = &owner.store {
            store.recover_socket(&config.socket_path)?;
        }
        let mut server = Server::bind_streaming(config, move |mut req, peer, sender| {
            let _timer = &timer;
            if req.op == "hello" {
                return runtime.hello(&req.params, max_line);
            }
            if req.op == "describe" {
                return catalog.page(&req);
            }
            let Some(who) = resolve
                .resolve(req.token.as_deref(), peer)
                .filter(Identity::is_valid)
            else {
                return denied();
            };
            let session = req
                .params
                .as_object_mut()
                .and_then(|p| p.remove("session_id"));
            let Some(op) = manifest::lookup(&req.op) else {
                return missing();
            };
            if op.handler == Handler::Identity {
                if session.as_ref().is_some_and(|id| id != &who.session_id)
                    || req.params != json!({})
                {
                    return denied();
                }
                return Response::ok(json!({"session_id":who.session_id,"agent":who.agent,
                    "address":format!("{}/{}",who.session_id,who.agent)}));
            }
            if session != Some(json!(who.session_id)) {
                return denied();
            }
            if crate::protocol::size::json_len(&req.params) + ENVELOPE > max_line {
                return invalid("payload too large for coordination frames");
            }
            let read = op.handler == Handler::ReadResource;
            let projection = if op.mode == Mode::Project {
                req.params.as_object_mut().and_then(|p| p.remove("fields"))
            } else {
                None
            };
            let result = if matches!(op.handler, Handler::Wake | Handler::Wait) {
                // Older wait adapters redeem a one-shot ticket and recheck in the host.
                let wake = op.handler == Handler::Wake;
                let token = req.token.take();
                let result = if wake {
                    runtime.wake(&who, &req, sender)
                } else {
                    runtime.wait(&who, req, sender)
                };
                if (wake || recheck_wait) && !resolve.revalidate(token.as_deref(), peer, &who) {
                    return denied();
                }
                result
            } else {
                runtime.dispatch(&who, req, op)
            };
            projected_response(result, projection, read)
        })?;
        // Only committed notifications may advance this service's replay sequence.
        server.managed_bus = true;
        #[cfg(all(unix, feature = "persistence"))]
        if let Some(store) = &owner.store {
            store.remember_socket(server.socket_path(), server.endpoint_identity())?;
        }
        owner.wake_timer();
        Ok(server)
    }
}

fn projected_response(result: ResultData, projection: Option<Value>, read: bool) -> Response {
    let result = match projection {
        Some(fields) => {
            result.and_then(|data| crate::project_fields(data, &json!({"fields": fields})))
        }
        None => result,
    };
    match result {
        Ok(data) if read => {
            let next = data["next"].as_u64().unwrap();
            let more = data["more"] == true;
            Response::ok_delta(data, next, more)
        }
        Ok(data) => Response::ok(data),
        Err(err) => err,
    }
}
