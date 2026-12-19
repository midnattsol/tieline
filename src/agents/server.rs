//! Protocol negotiation, authentication and request routing.
use super::*;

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

    pub(super) fn serve(
        self,
        config: ServerConfig,
        resolve: impl Authorizer,
        recheck_wait: bool,
    ) -> Result<Server, TransportError> {
        let resolve = Arc::new(resolve);
        let auth = resolve.clone();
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
        let max_line = config.max_line_bytes.max(1024);
        let runtime = Arc::new(self);
        runtime.start_timer()?;
        let config = config.with_event_bus(runtime.bus.clone());
        let description =
            json!({"manifest":manifest::build(config.capabilities(), runtime.history > 0)});
        let mut server = Server::bind_streaming(config, move |mut req, peer, sender| {
            if req.op == "hello" {
                return runtime.hello(&req.params, max_line);
            }
            if req.op == "describe" {
                return Response::ok(description.clone());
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
            if req.op == "agent.identity" {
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
            if crate::protocol::size::json_len(&req.params) + 1024 > max_line {
                return invalid("payload too large for coordination frames");
            }
            let read = req.op == "resource.read";
            let projection = if manifest::PROJECTED.contains(&req.op.as_str()) {
                req.params.as_object_mut().and_then(|p| p.remove("fields"))
            } else {
                None
            };
            let result = if matches!(req.op.as_str(), "agent.wake" | "wait") {
                // Older wait adapters redeem a one-shot ticket and recheck in the host.
                let wake = req.op == "agent.wake";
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
                runtime.run(&who, req)
            };
            projected_response(result, projection, read)
        })?;
        // Only committed notifications may advance this service's replay sequence.
        server.managed_bus = true;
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
