//! Generic inspector and bounded, read-only interoperability probes.
use super::{
    Result, help,
    output::{Output, plain},
};
use serde_json::{Value, json};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};
use tieline::{Client, Manifest, Request, Response, discover_services};

pub(super) fn resolve(target: &str) -> Result<PathBuf> {
    let path = Path::new(target);
    if path.components().count() > 1
        || target.ends_with(".sock")
        || (path.exists() && !path.is_dir())
    {
        return Ok(path.into());
    }
    let mut matches = discover_services().into_iter().filter(|e| {
        e.tool == target
            || e.pid
                .is_some_and(|pid| format!("{}@{pid}", e.tool) == target)
    });
    let endpoint = matches.next().ok_or_else(|| {
        format!("Service {target:?} was not found. Run 'tieline discover' or pass a socket path.")
    })?;
    if matches.next().is_some() {
        return Err(format!("Multiple services match {target:?}. Run 'tieline discover' and select tool@pid or a socket path.").into());
    }
    Ok(endpoint.socket_path)
}

pub(super) fn discover(doctor: bool, output: Output) -> Result<()> {
    let mut failed = false;
    let services = discover_services();
    if output == Output::Human {
        if services.is_empty() {
            println!(
                "No services found in {}.\nStart a Tieline service or pass a socket path to 'tieline doctor'.",
                plain(&tieline::tieline_runtime_dir().display().to_string())
            );
        } else if !doctor {
            println!("  {:24}Socket", "Target");
        }
    }
    for service in services {
        let mut row = json!({"tool":service.tool,"pid":service.pid,"socket":service.socket_path});
        if doctor {
            // Never forward an ambient credential to all discovered services.
            match describe(&service.socket_path, None, false, None, false) {
                Ok(report) => row["report"] = report,
                Err(err) => {
                    failed = true;
                    row["error"] = json!(err.to_string());
                }
            }
        }
        if output == Output::Json {
            println!("{row}");
            continue;
        }
        let mut target = plain(&service.tool);
        if let Some(pid) = service.pid {
            target.push_str(&format!("@{pid}"))
        }
        println!(
            "  {target:24}{}",
            plain(&service.socket_path.display().to_string())
        );
        if let Some(report) = row.get("report") {
            output.report(report)
        }
        if let Some(e) = row["error"].as_str() {
            println!("  [failed] {}", plain(e))
        }
    }
    if failed {
        return Err("one or more services failed diagnostics".into());
    }
    Ok(())
}

fn read_description(response: Response) -> Result<Manifest> {
    if let Some(error) = response.error {
        return Err(format!("describe failed ({})", plain(&error.message)).into());
    }
    if !response.ok {
        return Err("describe failed".into());
    }

    let manifest = Manifest::from_description(response.data.ok_or("empty describe")?)?;
    manifest.validate()?;
    Ok(manifest)
}

pub(super) fn run(cmd: &str, args: &[String], token: Option<&str>, output: Output) -> Result<()> {
    let (target, explicit, rest) = match args {
        [flag, path, tail @ ..] if flag == "--socket" && !path.starts_with("--") => {
            (path, true, tail)
        }
        [name, tail @ ..] if !name.starts_with('-') => (name, false, tail),
        _ => return Err(help::invalid(cmd, "Provide a service name or socket path.").into()),
    };
    let (topic, probe) = check_options(cmd, rest)?;
    let path = if explicit {
        PathBuf::from(target)
    } else {
        resolve(target)?
    };
    let report = describe(&path, token, cmd == "check", topic, probe)
        .map_err(|err| format!("{cmd} failed for {target:?} ({err})."))?;
    output.report(&report);
    Ok(())
}

fn check_options<'a>(cmd: &str, mut rest: &'a [String]) -> Result<(Option<&'a str>, bool)> {
    let mut topic = None;
    let mut probe = false;
    while !rest.is_empty() {
        rest = match rest {
            [flag, value, tail @ ..]
                if flag == "--topic"
                    && !value.starts_with("--")
                    && topic.is_none()
                    && cmd == "check" =>
            {
                topic = Some(value.as_str());
                tail
            }
            [flag, tail @ ..] if flag == "--probe-limit" && !probe && cmd == "check" => {
                probe = true;
                tail
            }
            _ => {
                return Err(help::invalid(
                    cmd,
                    &format!("Unexpected or incomplete option {:?}.", rest[0]),
                )
                .into());
            }
        };
    }
    Ok((topic, probe))
}

fn describe(
    path: &Path,
    token: Option<&str>,
    check: bool,
    topic: Option<&str>,
    probe: bool,
) -> Result<Value> {
    let start = Instant::now();
    let client = Client::new(path).with_timeout(Duration::from_secs(3));
    let mut session = client.connect_session()?;
    let mut request = Request::new("describe", json!({})).with_id(1);
    request.token = token.map(str::to_owned);
    let manifest = read_description(session.describe(&request)?)?;
    let bytes = session.last_frame_bytes();
    let latency = start.elapsed().as_micros();
    let advertised = manifest.capabilities()?;
    let caps = advertised.clone().unwrap_or_default();
    if caps.max_frame_bytes.is_some_and(|limit| bytes > limit) {
        return Err("describe exceeds advertised frame limit".into());
    }
    let mut report = json!({"tool":manifest.tool,"version":manifest.version,"protocol":manifest.protocol,
        "operations":manifest.ops.len(),"describe_us":latency,"response_bytes":bytes,
        "capabilities":advertised});
    if check {
        let completed_id = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_nanos() as u64
            % (1 << 52);
        let second = read_description(session.describe(&request.with_id(completed_id))?)?;
        if second.tool != manifest.tool || second.version != manifest.version {
            return Err("inconsistent service identity".into());
        }
        let mut passed = vec!["manifest", "request_ids", "persistent_session"];
        if caps.max_frame_bytes.is_some() {
            passed.push("describe_fits_limit");
        }
        if caps.cancellation {
            // No outstanding request on this process. Probe the unknown-target case.
            let mut cancel = Request::cancel(completed_id).with_id(3);
            cancel.token = token.map(str::to_owned);
            let r = session.call(&cancel)?;
            if !r.ok || r.data.as_ref().and_then(|d| d["cancelled"].as_bool()) != Some(false) {
                return Err("invalid unknown-target cancellation reply".into());
            }
            passed.push("cancel_unknown_target");
        }
        drop(session);
        if probe {
            probe_limit(
                &client,
                caps.max_frame_bytes.ok_or("no advertised frame limit")?,
                token,
            )?;
            passed.push("oversized_request_rejected");
        }
        if let Some(topic) = topic {
            let resumed = subscription(&client, topic, token, caps.replay)?;
            passed.push("subscription_lifecycle");
            if resumed {
                passed.push("resume_from_head");
            }
        }
        report["passed"] = json!(passed);
    }
    Ok(report)
}

fn subscription(client: &Client, topic: &str, token: Option<&str>, replay: bool) -> Result<bool> {
    if topic.trim().is_empty() {
        return Err("expected nonempty topic".into());
    }
    let mut session = client.connect_session()?;
    let mut req = Request::new("subscribe", json!({"topics":[topic]})).with_id(4);
    req.token = token.map(str::to_owned);
    let reply = session.call(&req)?;
    if !reply.ok {
        return Err("subscription refused".into());
    }
    let data = reply.data.ok_or("empty subscription")?;
    let id = data["subscription_id"]
        .as_u64()
        .ok_or("missing subscription id")?;
    if session.unsubscribe(Some(id))? != 1 || session.unsubscribe(Some(id))? != 0 {
        return Err("invalid unsubscribe count".into());
    }
    drop(session);
    let replay = replay || data.get("epoch").is_some();
    if replay {
        verify_replay(client, topic, token, serde_json::from_value(data)?)?;
    }
    Ok(replay)
}

fn verify_replay(
    client: &Client,
    topic: &str,
    token: Option<&str>,
    ack: tieline::ReplaySubscription,
) -> Result<()> {
    if ack.replayed != 0 || ack.epoch.is_empty() {
        return Err("invalid live replay metadata".into());
    }
    let mut resumed = client.connect_session()?;
    let next = resumed.subscribe_from(&[topic], ack.head, Some(&ack.epoch), token)?;
    if next.epoch != ack.epoch
        || next.head < ack.head
        || next.replayed as u64 > next.head - ack.head
    {
        return Err("invalid resumed cursor".into());
    }
    let mut seq = ack.head;
    let start = Instant::now();
    for _ in 0..next.replayed {
        let left = Duration::from_secs(3).saturating_sub(start.elapsed());
        if left.is_zero() {
            return Err("replay timeout".into());
        }
        let e = resumed
            .read_event_timeout(left)?
            .ok_or("incomplete replay")?;
        let n = e.seq.ok_or("missing replay sequence")?;
        if !tieline::topic_matches(topic, &e.event) || n <= seq || n > next.head {
            return Err("invalid replay frame".into());
        }
        seq = n;
    }
    Ok(())
}

// Explicit isolated fixture probe. A separate connection may be closed by the peer.
fn probe_limit(client: &Client, limit: usize, token: Option<&str>) -> Result<()> {
    if limit > 1024 * 1024 {
        return Err("probe limited to 1 MiB frames".into());
    }
    // Both probes must reach the fixture, including the deliberately oversized one.
    let client = Client::new(client.socket_path())
        .with_timeout(Duration::from_secs(3))
        .with_max_line_bytes(limit + 1);
    let mut req = Request::new("describe", json!({"pad":""}));
    req.token = token.map(str::to_owned);
    let extra = limit
        .checked_sub(serde_json::to_vec(&req)?.len())
        .ok_or("frame limit too small")?;
    req.params["pad"] = Value::String("x".repeat(extra));
    if !client.call(&req)?.ok {
        return Err("server rejected padded describe at the advertised limit".into());
    }
    req.params["pad"] = Value::String("x".repeat(extra + 1));
    let response = client.call(&req)?;
    if response.ok
        || response
            .error
            .is_none_or(|e| e.code != tieline::ErrorCode::InvalidRequest)
    {
        return Err("expected invalid_request for oversized frame".into());
    }
    Ok(())
}
