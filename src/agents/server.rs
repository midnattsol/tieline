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
        _directory: Option<&std::path::Path>,
    ) -> Result<Server, TransportError> {
        let max_line = config.max_line_bytes.max(1024);
        if max_line < MIN_FRAME {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("coordination requires at least {MIN_FRAME} frame bytes"),
            )
            .into());
        }
        self.frame_bytes = max_line;
        let config = config.with_event_bus(self.bus.clone());
        let catalog = manifest::Catalog::new(config.capabilities(), self.history > 0, max_line)?;
        #[cfg(feature = "persistence")]
        if let Some(directory) = _directory {
            if self.history == 0 {
                return Err(std::io::Error::other("persistent service needs history").into());
            }
            // Only a prior writer can have recorded an orphan. Acquire its lock
            // before recovery. Defer creating a new store until bind succeeds.
            if directory.join("writer.lock").try_exists()? {
                self.restore_store(directory)?;
                #[cfg(unix)]
                self.store
                    .as_ref()
                    .unwrap()
                    .recover_socket(&config.socket_path)?;
            }
        }
        let resolve = Arc::new(resolve);
        self.authorize_inbox(resolve.clone());
        let mut server = Server::bind_initialized(config, |_bound| {
            #[cfg(feature = "persistence")]
            if let Some(directory) = _directory
                && self.store.is_none()
            {
                self.restore_store(directory)?;
            }
            let runtime = Arc::new(self);
            let timer = runtime.start_timer()?;
            #[cfg(feature = "persistence")]
            if let Some(store) = &runtime.store {
                store.save(&mut runtime.state.lock().unwrap(), || {
                    #[cfg(unix)]
                    store.remember_socket(_bound.socket_path(), _bound.endpoint_identity())?;
                    Ok(())
                })?;
            }
            runtime.activate_timer(&timer);
            Ok(Self::handler(
                runtime,
                timer,
                catalog,
                resolve,
                recheck_wait,
            ))
        })?;
        // Only committed notifications may advance this service's replay sequence.
        server.managed_bus = true;
        Ok(server)
    }

    fn handler(
        runtime: Arc<Self>,
        timer: registry::Timer,
        catalog: manifest::Catalog,
        resolve: Arc<impl Authorizer>,
        recheck_wait: bool,
    ) -> impl Fn(Request, PeerCred, &crate::EventSender) -> Response {
        let max_line = runtime.frame_bytes;
        move |mut req, peer, sender| {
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
        }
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
