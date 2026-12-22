use super::*;

fn handle_hub_meta_op(hub: &Hub, id: &Value, op: &str) -> Value {
    if op == "refresh" {
        hub.refresh();
    }
    let services = hub.services();
    let mut budget = 32 * 1024;
    let list: Vec<Value> = services
        .iter()
        .map(|s| {
            json!({
                "id": s.id,
                "tool": s.endpoint.tool,
                "pid": s.endpoint.pid,
                "workspace": s.manifest.workspace,
            })
        })
        .take_while(|item| {
            let size = crate::protocol::size::json_len(item) + 1;
            if size > budget {
                return false;
            }
            budget -= size;
            true
        })
        .collect();
    let text = serde_json::to_string(&json!({
        "ok": true,
        "services": list,
        "truncated": list.len() < services.len(),
    }))
    .unwrap_or_default();
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "result": {
            "content": [{ "type": "text", "text": text }],
            "isError": false,
        }
    })
}

pub(super) fn execute_tools_call<F, E>(
    hub: &Hub,
    id: &Value,
    params: &Value,
    config: McpBridgeConfig,
    authorize: &mut F,
    cancel_slot: Option<&Arc<CancelSlot>>,
    on_event: E,
) -> Value
where
    F: FnMut(&HubService, &Request, Option<&OpSpec>) -> Result<(), String>,
    E: FnMut(Event),
{
    let name = params.get("name").and_then(Value::as_str).unwrap_or("");
    let kind = match name {
        "tieline_read" => ToolKind::Read,
        "tieline_write" => ToolKind::Write,
        "tieline_call" if config.expose_legacy_tieline_call => ToolKind::Legacy,
        _ => return jsonrpc_err(id, -32602, format!("unknown tool: {name}")),
    };

    let args = &params["arguments"];
    let Some(service) = args.get("service").and_then(Value::as_str) else {
        return jsonrpc_err(id, -32602, "missing string 'service'".to_owned());
    };
    let Some(op) = args.get("op").and_then(Value::as_str) else {
        return jsonrpc_err(id, -32602, "missing string 'op'".to_owned());
    };

    let tieline_req_id = NEXT_MCP_TIELINE_REQ_ID.fetch_add(1, Ordering::Relaxed);
    if cancel_slot.is_some_and(|s| s.cancelled.load(Ordering::SeqCst)) {
        return tool_err_json(
            id,
            tieline_req_id,
            ErrorCode::Cancelled,
            "cancelled by client",
        );
    }
    let tieline_req = match tool_request(id, args, op, tieline_req_id) {
        Ok(req) => req,
        Err(err) => return err,
    };
    if let Some(early) = preflight_tool_call(hub, id, kind, service, op, tieline_req_id) {
        return early;
    }
    let client_timeout = tieline_req
        .timeout_ms
        .map(|ms| Duration::from_millis(ms.min(600_000)).saturating_add(Duration::from_secs(2)))
        .unwrap_or_else(|| hub.timeout().max(Duration::from_secs(62)));

    let mut cancelled = false;
    let tieline_resp = hub.call_with_events(
        service,
        &tieline_req,
        client_timeout,
        |svc, req, spec| {
            // Validate and cancel the exact endpoint selected for this call,
            // even if the cached catalog is refreshed concurrently.
            if kind == ToolKind::Read
                && spec.map_or_else(|| !matches!(op, "describe" | "ping"), OpSpec::is_write)
            {
                return Err(format!("operation '{service}.{op}' denied in tieline_read"));
            }
            authorize(svc, req, spec)?;
            if let Some(slot) = cancel_slot {
                *slot.target.lock().unwrap_or_else(PoisonError::into_inner) =
                    Some((svc.endpoint.socket_path.clone(), tieline_req_id));
                if slot.cancelled.load(Ordering::SeqCst) {
                    cancelled = true;
                    return Err("cancelled by client".into());
                }
            }
            Ok(())
        },
        on_event,
    );
    if cancelled {
        return tool_err_json(
            id,
            tieline_req_id,
            ErrorCode::Cancelled,
            "cancelled by client",
        );
    }
    tool_result_json(id, &tieline_resp)
}

fn preflight_tool_call(
    hub: &Hub,
    id: &Value,
    kind: ToolKind,
    service: &str,
    op: &str,
    tieline_req_id: u64,
) -> Option<Value> {
    if service == "hub" {
        return Some(match kind {
            ToolKind::Read | ToolKind::Legacy if matches!(op, "list" | "refresh") => {
                handle_hub_meta_op(hub, id, op)
            }
            ToolKind::Write => tool_err_json(
                id,
                tieline_req_id,
                ErrorCode::InvalidRequest,
                "service 'hub' is only supported via tieline_read",
            ),
            _ => tool_err_json(
                id,
                tieline_req_id,
                ErrorCode::Denied,
                format!(
                    "operation 'hub.{op}' denied in tieline_read: only 'list' and 'refresh' are allowed"
                ),
            ),
        });
    }
    if hub
        .resolve(service)
        .is_err_and(|e| e.kind() == io::ErrorKind::NotFound)
    {
        hub.refresh();
    }
    None
}

fn tool_request(id: &Value, args: &Value, op: &str, tieline_req_id: u64) -> Result<Request, Value> {
    if args.get("params").is_some_and(|p| !p.is_object())
        || ["cursor", "max_bytes", "timeout_ms"]
            .iter()
            .any(|key| args.get(key).is_some_and(|v| !v.is_u64()))
    {
        return Err(jsonrpc_err(
            id,
            -32602,
            "invalid parameters or budget".into(),
        ));
    }
    let op_params = args.get("params").cloned().unwrap_or_else(|| json!({}));
    let mut tieline_req = Request::new(op, op_params).with_id(tieline_req_id);
    if let Some(key) = args.get("idempotency_key") {
        let Some(key) = key.as_str() else {
            return Err(jsonrpc_err(
                id,
                -32602,
                "invalid idempotency_key".to_owned(),
            ));
        };
        tieline_req = tieline_req.with_idempotency_key(key);
    }
    if let Some(c) = args.get("cursor").and_then(Value::as_u64) {
        tieline_req = tieline_req.with_cursor(c);
    }
    if let Some(mb) = args.get("max_bytes").and_then(Value::as_u64) {
        tieline_req = tieline_req.with_max_bytes(
            usize::try_from(mb).map_err(|_| jsonrpc_err(id, -32602, "invalid max_bytes".into()))?,
        );
    }
    if let Some(ms) = args.get("timeout_ms").and_then(Value::as_u64) {
        tieline_req = tieline_req.with_timeout_ms(ms.min(600_000));
    }

    Ok(tieline_req)
}
