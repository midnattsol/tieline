use super::*;

#[test]
fn grant_table_enforces_scope_ttl_token_and_pid() {
    let mut table = GrantTable::default();
    assert!(!table.allows_read("pane:1"));
    assert!(!table.allows_write("pane:1"));

    table.set(
        "pane:1",
        Grant {
            scope: CapabilityScope::ReadOnly,
            expires_at_unix: Some(1_000),
            token: None,
            allowed_pid: None,
        },
    );
    assert_eq!(table.scope_for_at("pane:1", 999), CapabilityScope::ReadOnly);
    assert_eq!(table.scope_for_at("pane:1", 1_000), CapabilityScope::None);

    table.set(
        "pane:secret",
        Grant::permanent(CapabilityScope::ReadWrite)
            .with_token("tok-123")
            .with_pid(4242),
    );
    assert!(!table.allows_read_with_token("pane:secret", None));
    assert!(!table.allows_read_with_token("pane:secret", Some("wrong")));
    assert_eq!(
        table.scope_for_full("pane:secret", 100, Some("tok-123"), Some(9999)),
        CapabilityScope::None
    );
    assert_eq!(
        table.scope_for_full("pane:secret", 100, Some("tok-123"), Some(4242)),
        CapabilityScope::ReadWrite
    );

    table.set("pane:2", Grant::permanent(CapabilityScope::ReadWrite));
    assert!(table.allows_read("pane:2"));
    assert!(table.allows_write("pane:2"));
    assert!(table.revoke("pane:2"));
    assert!(!table.allows_read("pane:2"));
}

#[test]
fn delta_slice_tracks_cursor_and_respects_utf8_byte_budget() {
    let lines: Vec<String> = vec![
        "line 0".to_owned(),
        "line 1".to_owned(),
        "error: café 💥".to_owned(),
    ];
    let d1 = slice_delta_lines(&lines, 10, None, 1024);
    assert_eq!(d1.next_cursor, 13);
    assert!(!d1.truncated);
    assert_eq!(d1.text, "line 0\nline 1\nerror: café 💥");

    let d2 = slice_delta_lines(&lines, 10, Some(13), 1024);
    assert_eq!(d2.text, "");
    assert_eq!(d2.next_cursor, 13);

    let d3 = slice_delta_lines(&lines, 10, Some(10), 10);
    assert!(d3.truncated);
    assert!(d3.text.len() <= 10);
    assert!(d3.text.ends_with("💥"));
}

#[test]
fn manifest_compact_text_is_concise_and_omits_schema() {
    let m = Manifest::new(
        "edda",
        "0.1.0",
        vec![
            OpSpec {
                op: "list".to_owned(),
                usage: "list".to_owned(),
                summary: "List tabs and panes".to_owned(),
                requires_write: false,
                effect: OpEffect::ReadOnly,
                idempotent: true,
                params_schema: Some(json!({ "type": "object", "properties": {} })),
            },
            OpSpec {
                op: "send".to_owned(),
                usage: "send <pane> <text>".to_owned(),
                summary: "Write text to a shared pane".to_owned(),
                requires_write: true,
                effect: OpEffect::Write,
                idempotent: false,
                params_schema: None,
            },
        ],
    )
    .with_workspace("/home/user/repo");
    let text = m.to_compact_text();
    assert!(text.contains("edda 0.1.0 (tieline/1) [/home/user/repo]"));
    assert!(text.contains("[ro] list:"));
    assert!(text.contains("[rw] send <pane> <text>:"));
    assert!(!text.contains("properties"));
}

#[test]
fn grant_table_named_grants_isolate_concurrent_sessions_on_same_resource() {
    let mut table = GrantTable::default();
    assert!(table.is_empty());

    table.insert_grant(
        "sess-plan",
        "ws:/repo",
        Grant::with_ttl_secs(CapabilityScope::ReadOnly, 60).with_token("tok-ro"),
    );
    table.insert_grant(
        "sess-auto",
        "ws:/repo",
        Grant::with_ttl_secs(CapabilityScope::ReadWrite, 60).with_token("tok-rw"),
    );
    assert_eq!(table.len(), 2);

    let now = tieline::unix_now_secs();
    assert_eq!(
        table.scope_for_full("ws:/repo", now, None, None),
        CapabilityScope::None
    );
    assert_eq!(
        table.scope_for_full("ws:/repo", now, Some("tok-ro"), None),
        CapabilityScope::ReadOnly
    );
    assert_eq!(
        table.scope_for_full("ws:/repo", now, Some("tok-rw"), None),
        CapabilityScope::ReadWrite
    );
    assert_eq!(
        table.max_scope_for_caller(now, Some("tok-ro"), None),
        CapabilityScope::ReadOnly
    );
    assert_eq!(
        table.max_scope_for_caller(now, Some("tok-rw"), None),
        CapabilityScope::ReadWrite
    );

    assert!(table.revoke_grant("sess-auto"));
    assert_eq!(table.len(), 1);
    assert_eq!(
        table.scope_for_full("ws:/repo", now, Some("tok-rw"), None),
        CapabilityScope::None
    );
    assert_eq!(
        table.scope_for_full("ws:/repo", now, Some("tok-ro"), None),
        CapabilityScope::ReadOnly
    );

    table.insert_grant(
        "sess-expired",
        "ws:/repo",
        Grant {
            scope: CapabilityScope::ReadWrite,
            expires_at_unix: Some(1),
            token: Some("tok-old".to_owned()),
            allowed_pid: None,
        },
    );
    table.prune_expired();
    assert_eq!(table.len(), 1);
}
