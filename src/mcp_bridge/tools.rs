use super::*;

fn handle_hub_meta_op(hub: &Hub, id: &Value, op: &str) -> Value {
    if op == "refresh" {
        hub.refresh();
    }
    let list: Vec<Value> = hub
        .services()
        .into_iter()
        .map(|s| {
            json!({
                "id": s.id,
                "tool": s.endpoint.tool,
                "pid": s.endpoint.pid,
                "workspace": s.manifest.workspace,
            })
        })
        .collect();
    let text = serde_json::to_string(&json!({
        "ok": true,
        "services": list,
        "instructions": hub.compact_instructions(),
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
    if let Some(early) = preflight_tool_call(hub, id, kind, service, op, tieline_req_id) {
        return early;
    }

    let tieline_req = match tool_request(id, args, op, tieline_req_id) {
        Ok(req) => req,
        Err(err) => return err,
    };
    let client_timeout = tieline_req
        .timeout_ms
        .map(|ms| Duration::from_millis(ms.min(600_000)).saturating_add(Duration::from_secs(2)))
        .unwrap_or_else(|| hub.timeout().max(Duration::from_secs(62)));

    if let Some(slot) = cancel_slot {
        if let Some(sock) = hub.socket_for(service) {
            *slot.target.lock().unwrap_or_else(PoisonError::into_inner) =
                Some((sock, tieline_req_id));
        }
        if slot.cancelled.load(Ordering::SeqCst) {
            return tool_err_json(
                id,
                tieline_req_id,
                ErrorCode::Cancelled,
                "cancelled by client",
            );
        }
    }

    let tieline_resp =
        hub.call_with_events(service, &tieline_req, client_timeout, authorize, on_event);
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
    if hub.find(service).is_none() {
        hub.refresh();
    }
    if kind == ToolKind::Read
        && !matches!(op, "describe" | "ping")
        && let Some(svc) = hub.find(service)
        && !svc
            .manifest
            .ops
            .iter()
            .find(|o| o.op == op)
            .is_some_and(|s| !s.is_write())
    {
        return Some(tool_err_json(
            id,
            tieline_req_id,
            ErrorCode::Denied,
            format!(
                "operation '{service}.{op}' denied in tieline_read: only read-only ops are allowed"
            ),
        ));
    }
    None
}

fn tool_request(id: &Value, args: &Value, op: &str, tieline_req_id: u64) -> Result<Request, Value> {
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
        tieline_req = tieline_req.with_max_bytes(mb as usize);
    }
    if let Some(ms) = args.get("timeout_ms").and_then(Value::as_u64) {
        tieline_req = tieline_req.with_timeout_ms(ms.min(600_000));
    }

    Ok(tieline_req)
}
