use batonloom::adapters::{
    AdapterErrorCode, AdapterRegistry, DriverKind, DriverLimits, ProcessDriver, ProcessRunRequest,
    RequestedCapability, ResumeContext, SessionScope, TurnContext, TurnEvent,
    load_manifest_from_path, parse_manifest_str, plan_launch,
};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

fn temp_dir(label: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!("batonloom-p201a-{label}-{nanos}"));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn compiled_worker_exe() -> &'static Path {
    static WORKER: OnceLock<PathBuf> = OnceLock::new();
    WORKER
        .get_or_init(|| {
            let dir = temp_dir("worker build");
            let exe_name = if cfg!(windows) {
                "test_cli_worker.exe"
            } else {
                "test_cli_worker"
            };
            let out = dir.join(exe_name);
            let src = Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("tests")
                .join("support")
                .join("test_cli_worker.rs");
            let status = Command::new("rustc")
                .args(["--edition", "2024", "-O", "-o"])
                .arg(&out)
                .arg(&src)
                .status()
                .expect("rustc must compile test_cli_worker.rs");
            assert!(status.success(), "failed to compile test_cli_worker.rs");
            out
        })
        .as_path()
}

fn cli_bin() -> &'static str {
    env!("CARGO_BIN_EXE_batonloom")
}

fn ctx(instance: &str, session: &str, req: &str, turn: &str) -> TurnContext {
    TurnContext {
        instance_id: instance.to_owned(),
        session_id: session.to_owned(),
        request_id: req.to_owned(),
        turn_id: turn.to_owned(),
    }
}

fn jsonl_a_manifest(program: &str, extra_args: Vec<Value>) -> Value {
    let mut args = vec![json!("--mode"), json!("jsonl_a")];
    args.extend(extra_args);
    json!({
        "version": 1,
        "id": "profile-a",
        "label": "Profile A",
        "driver": "process",
        "program": program,
        "args": args,
        "options": [
            {"id": "model", "label": "Model", "choices": ["small", "large"]},
            {"id": "effort", "label": "Effort", "choices": ["low", "high"]}
        ],
        "input": "stdin_text",
        "output": {
            "format": "jsonl",
            "event": "/type",
            "map": {"token": "delta", "final": "result", "failed": "error"},
            "text": "/data/text",
            "session": "/data/id"
        },
        "resume": {"flag": "--resume"}
    })
}

#[test]
fn a0_five_control_commands_match_contract() {
    let ex = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("examples")
        .join("adapters");

    // 1. validate example-cli.json
    let out1 = Command::new(cli_bin())
        .args(["adapter", "validate"])
        .arg(ex.join("example-cli.json"))
        .output()
        .unwrap();
    assert_eq!(out1.status.code(), Some(0));
    let v1: Value = serde_json::from_slice(&out1.stdout).unwrap();
    assert_eq!(v1["version"], 1);
    assert_eq!(v1["id"], "example-cli");
    assert_eq!(v1["driver"], "process");
    assert_eq!(v1["valid"], true);
    assert_eq!(v1["capabilities"]["confirmed"]["auto_send"], false);
    assert_eq!(v1["capabilities"]["launch_consent"], false);

    // 2. plan example-cli.json --set model=large --set effort=high
    let out2 = Command::new(cli_bin())
        .args(["adapter", "plan"])
        .arg(ex.join("example-cli.json"))
        .args(["--set", "model=large", "--set", "effort=high"])
        .output()
        .unwrap();
    assert_eq!(out2.status.code(), Some(0));
    let v2: Value = serde_json::from_slice(&out2.stdout).unwrap();
    assert_eq!(v2["id"], "example-cli");
    assert_eq!(v2["driver"], "process");
    assert_eq!(v2["program"], "example-cli");
    assert_eq!(v2["executed"], false);
    assert_eq!(
        v2["args"],
        json!(["run", "--json", "--model", "large", "--reasoning", "high"])
    );

    // 3. plan example-text.json
    let out3 = Command::new(cli_bin())
        .args(["adapter", "plan"])
        .arg(ex.join("example-text.json"))
        .output()
        .unwrap();
    assert_eq!(out3.status.code(), Some(0));
    let v3: Value = serde_json::from_slice(&out3.stdout).unwrap();
    assert_eq!(v3["id"], "example-text");
    assert_eq!(v3["args"], json!(["--stdin"]));
    assert_eq!(v3["output_format"], "text");
    assert_eq!(v3["executed"], false);

    // 4. plan example-terminal.json
    let out4 = Command::new(cli_bin())
        .args(["adapter", "plan"])
        .arg(ex.join("example-terminal.json"))
        .output()
        .unwrap();
    assert_eq!(out4.status.code(), Some(0));
    let v4: Value = serde_json::from_slice(&out4.stdout).unwrap();
    assert_eq!(v4["id"], "example-terminal");
    assert_eq!(v4["driver"], "terminal");
    assert_eq!(v4["auto_send"], false);
    assert_eq!(v4["executed"], false);

    // 5. plan example-cli.json --set effort=impossible -> exit 2 invalid_option
    let out5 = Command::new(cli_bin())
        .args(["adapter", "plan"])
        .arg(ex.join("example-cli.json"))
        .args(["--set", "effort=impossible"])
        .output()
        .unwrap();
    assert_eq!(out5.status.code(), Some(2));
    assert!(out5.stdout.is_empty());
    let e5: Value = serde_json::from_slice(&out5.stderr).unwrap();
    assert_eq!(e5["code"], "invalid_option");

    // Duplicate --set key rejected with exit 2.
    let out6 = Command::new(cli_bin())
        .args(["adapter", "plan"])
        .arg(ex.join("example-cli.json"))
        .args(["--set", "model=small", "--set", "model=large"])
        .output()
        .unwrap();
    assert_eq!(out6.status.code(), Some(2));
    let e6: Value = serde_json::from_slice(&out6.stderr).unwrap();
    assert_eq!(e6["code"], "invalid_option");
}

#[test]
fn a1_validate_and_plan_never_spawn_existing_or_missing_program() {
    let dir = temp_dir("a1");
    let worker = compiled_worker_exe();
    let marker = dir.join("started.marker");

    let mut m1 = jsonl_a_manifest(
        &worker.to_string_lossy(),
        vec![
            json!("--marker"),
            json!(marker.to_string_lossy()),
            json!({"option": "model", "flag": "--model"}),
            json!({"option": "effort", "flag": "--effort"}),
        ],
    );
    let m1_path = dir.join("m1.json");
    std::fs::write(&m1_path, serde_json::to_string(&m1).unwrap()).unwrap();

    // Second distinct profile pointing to same executable.
    m1["id"] = json!("profile-a-alt");
    m1["args"] = json!([
        "--mode",
        "text",
        "--marker",
        marker.to_string_lossy(),
        {"option": "model", "flag": "-m"},
        {"option": "effort", "flag": "-e"}
    ]);
    m1["output"] = json!({"format": "text"});
    m1.as_object_mut().unwrap().remove("resume");
    let m2_path = dir.join("m2.json");
    std::fs::write(&m2_path, serde_json::to_string(&m1).unwrap()).unwrap();

    // Missing executable manifest must still validate and plan cleanly.
    let m3 = json!({
        "version": 1,
        "id": "missing-cli",
        "label": "Missing CLI",
        "driver": "process",
        "program": "nonexistent-batonloom-test-binary-xyz",
        "args": ["--stdin"],
        "input": "stdin_text",
        "output": {"format": "text"}
    });
    let m3_path = dir.join("m3.json");
    std::fs::write(&m3_path, serde_json::to_string(&m3).unwrap()).unwrap();

    for path in [&m1_path, &m2_path, &m3_path] {
        let val = Command::new(cli_bin())
            .args(["adapter", "validate"])
            .arg(path)
            .output()
            .unwrap();
        assert_eq!(val.status.code(), Some(0));

        let plan = Command::new(cli_bin())
            .args(["adapter", "plan"])
            .arg(path)
            .output()
            .unwrap();
        assert_eq!(plan.status.code(), Some(0));
    }
    assert!(
        !marker.exists(),
        "validate/plan MUST NOT execute the binary or create the marker file"
    );

    // Missing manifest file -> IO error exit code 1.
    let miss = Command::new(cli_bin())
        .args(["adapter", "validate"])
        .arg(dir.join("does-not-exist.json"))
        .output()
        .unwrap();
    assert_eq!(miss.status.code(), Some(1));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a2_invalid_manifests_rejected_without_leaking_raw_document() {
    let secret = "SUPER_SECRET_TOKEN_XYZ_999";
    let cases: Vec<(&str, String, AdapterErrorCode)> = vec![
        (
            "bad_version",
            format!(r#"{{"version":2,"id":"a","label":"{secret}","driver":"terminal","program":"p","args":[]}}"#),
            AdapterErrorCode::UnsupportedVersion,
        ),
        (
            "duplicate_key",
            format!(r#"{{"version":1,"id":"a","id":"b","label":"{secret}","driver":"terminal","program":"p","args":[]}}"#),
            AdapterErrorCode::InvalidManifest,
        ),
        (
            "unknown_field",
            format!(r#"{{"version":1,"id":"a","label":"L","driver":"terminal","program":"p","args":[],"extra":"{secret}"}}"#),
            AdapterErrorCode::InvalidManifest,
        ),
        (
            "missing_binding",
            r#"{"version":1,"id":"a","label":"L","driver":"process","program":"p","args":[],"options":[{"id":"model","label":"M","choices":["s"]}],"input":"stdin_text","output":{"format":"text"}}"#.to_owned(),
            AdapterErrorCode::InvalidManifest,
        ),
        (
            "bad_pointer",
            r#"{"version":1,"id":"a","label":"L","driver":"process","program":"p","args":[],"input":"stdin_text","output":{"format":"jsonl","event":"/bad~2ptr","map":{"f":"result"},"text":"/t"}}"#.to_owned(),
            AdapterErrorCode::InvalidManifest,
        ),
        (
            "relative_program",
            r#"{"version":1,"id":"a","label":"L","driver":"terminal","program":"./local-bin","args":[]}"#.to_owned(),
            AdapterErrorCode::InvalidManifest,
        ),
        (
            "bat_program",
            r#"{"version":1,"id":"a","label":"L","driver":"process","program":"tool.cmd","args":[],"input":"stdin_text","output":{"format":"text"}}"#.to_owned(),
            AdapterErrorCode::InvalidManifest,
        ),
        (
            "reserved_id",
            r#"{"version":1,"id":"process","label":"L","driver":"terminal","program":"p","args":[]}"#.to_owned(),
            AdapterErrorCode::InvalidManifest,
        ),
    ];

    for (name, raw, expected) in cases {
        let err = parse_manifest_str(&raw).expect_err(name);
        assert_eq!(err.code, expected, "case {name}: {err}");
        let rendered = serde_json::to_string(&err).unwrap();
        assert!(!rendered.contains(secret), "case {name} leaked secret!");
    }

    // Oversized manifest rejected.
    let big = " ".repeat(256 * 1024 + 10);
    assert_eq!(
        parse_manifest_str(&big).unwrap_err().code,
        AdapterErrorCode::InvalidManifest
    );

    // Registry ID conflict rejected.
    let mut reg = AdapterRegistry::new();
    let m = parse_manifest_str(
        r#"{"version":1,"id":"my-cli","label":"My","driver":"terminal","program":"p","args":[]}"#,
    )
    .unwrap();
    reg.register(m.clone()).unwrap();
    assert_eq!(
        reg.register(m).unwrap_err().code,
        AdapterErrorCode::InvalidManifest
    );
}

#[test]
fn a3_exact_argv_and_stdin_with_cyrillic_spaces_quotes_and_multiline() {
    let dir = temp_dir("a3");
    let worker = compiled_worker_exe();
    let raw = jsonl_a_manifest(
        &worker.to_string_lossy(),
        vec![
            json!("literal $(not-expanded) \"q\""),
            json!({"option": "model", "flag": "--model"}),
            json!({"option": "effort", "flag": "--effort"}),
        ],
    );
    let manifest = parse_manifest_str(&serde_json::to_string(&raw).unwrap()).unwrap();
    let mut selected = BTreeMap::new();
    selected.insert("model".to_owned(), "large".to_owned());
    // effort intentionally omitted -> neither flag nor value should appear in argv.
    let plan = plan_launch(&manifest, &selected, None, &[]).unwrap();
    assert_eq!(
        plan.args,
        vec![
            "--mode",
            "jsonl_a",
            "literal $(not-expanded) \"q\"",
            "--model",
            "large"
        ]
    );

    let prompt = "Привет \"мир\"!\nВторая строка: a=b; c='d' $(echo nope)";
    assert!(!plan.args.iter().any(|a| a.contains("Привет")));

    let out = ProcessDriver::execute(ProcessRunRequest {
        manifest,
        plan,
        executable_path: worker.to_path_buf(),
        working_dir: dir.clone(),
        context: ctx("inst-1", "sess-1", "req-1", "turn-1"),
        prompt_text: prompt.to_owned(),
        limits: DriverLimits::default(),
        timeout: Duration::from_secs(10),
        cancel: Arc::new(AtomicBool::new(false)),
    })
    .unwrap();

    assert_eq!(out.exit_code, 0);
    assert!(out.final_text.contains(&format!("STDIN={prompt}")));
    assert!(out.final_text.contains("literal $(not-expanded) \\\"q\\\""));
    assert!(out.final_text.contains("\"--model\",\"large\""));
    assert!(!out.final_text.contains("--effort"));
    assert_eq!(out.deltas.len(), 1);
    assert_eq!(out.ignored_unknown_events, 1);
    assert_eq!(out.native_session_id.as_deref(), Some("nat-a-1"));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a4_text_and_jsonl_b_split_utf8_crlf_and_parallel_sessions() {
    let dir = temp_dir("a4");
    let worker = compiled_worker_exe();

    // Text profile.
    let text_m = parse_manifest_str(
        &serde_json::to_string(&json!({
            "version": 1,
            "id": "txt-cli",
            "label": "Text CLI",
            "driver": "process",
            "program": worker.to_string_lossy(),
            "args": ["--mode", "text"],
            "input": "stdin_text",
            "output": {"format": "text"}
        }))
        .unwrap(),
    )
    .unwrap();
    let text_plan = plan_launch(&text_m, &BTreeMap::new(), None, &[]).unwrap();

    // Alternate JSONL schema B with split UTF-8, CRLF, no final LF, stdin_jsonl.
    let b_m = parse_manifest_str(
        &serde_json::to_string(&json!({
            "version": 1,
            "id": "alt-jsonl",
            "label": "Alt JSONL",
            "driver": "process",
            "program": worker.to_string_lossy(),
            "args": ["--mode", "jsonl_b_split_crlf"],
            "input": "stdin_jsonl",
            "output": {
                "format": "jsonl",
                "event": "/kind",
                "map": {"chunk": "delta", "done": "result", "err": "error"},
                "text": "/payload/body",
                "session": "/meta/sid"
            }
        }))
        .unwrap(),
    )
    .unwrap();
    let b_plan = plan_launch(&b_m, &BTreeMap::new(), None, &[]).unwrap();

    let w_text = worker.to_path_buf();
    let w_b = worker.to_path_buf();
    let d1 = dir.clone();
    let d2 = dir.clone();

    let h1 = std::thread::spawn(move || {
        ProcessDriver::execute(ProcessRunRequest {
            manifest: text_m,
            plan: text_plan,
            executable_path: w_text,
            working_dir: d1,
            context: ctx("inst-txt", "sess-txt", "req-txt", "turn-1"),
            prompt_text: "hello".to_owned(),
            limits: DriverLimits::default(),
            timeout: Duration::from_secs(10),
            cancel: Arc::new(AtomicBool::new(false)),
        })
    });
    let h2 = std::thread::spawn(move || {
        ProcessDriver::execute(ProcessRunRequest {
            manifest: b_m,
            plan: b_plan,
            executable_path: w_b,
            working_dir: d2,
            context: ctx("inst-b", "sess-b", "req-b", "turn-1"),
            prompt_text: "привет".to_owned(),
            limits: DriverLimits::default(),
            timeout: Duration::from_secs(10),
            cancel: Arc::new(AtomicBool::new(false)),
        })
    });

    let r1 = h1.join().unwrap().unwrap();
    let r2 = h2.join().unwrap().unwrap();
    assert_eq!(r1.context.session_id, "sess-txt");
    assert_eq!(r1.final_text, "ECHO_TEXT:hello");
    assert_eq!(r2.context.session_id, "sess-b");
    assert_eq!(r2.final_text, "Привет 🚀");
    assert_eq!(r2.deltas.len(), 1);
    assert!(
        matches!(&r2.deltas[0], TurnEvent::Delta { context, text } if context.session_id == "sess-b" && text == "д-")
    );
    assert_eq!(r2.native_session_id.as_deref(), Some("nat-b-42"));
    assert_eq!(r2.ignored_unknown_events, 1);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a5_errors_limits_stderr_flood_timeout_and_cancel() {
    let dir = temp_dir("a5");
    let worker = compiled_worker_exe();

    let run_mode =
        |mode: &str, limits: DriverLimits, timeout: Duration, cancel: Arc<AtomicBool>| {
            let m = parse_manifest_str(
                &serde_json::to_string(&jsonl_a_manifest(
                    &worker.to_string_lossy(),
                    vec![
                        json!({"option": "model", "flag": "--model"}),
                        json!({"option": "effort", "flag": "--effort"}),
                    ],
                ))
                .unwrap()
                .replace("jsonl_a", mode),
            )
            .unwrap();
            let plan = plan_launch(&m, &BTreeMap::new(), None, &[]).unwrap();
            ProcessDriver::execute(ProcessRunRequest {
                manifest: m,
                plan,
                executable_path: worker.to_path_buf(),
                working_dir: dir.clone(),
                context: ctx("inst", "sess", "req", "turn"),
                prompt_text: "x".to_owned(),
                limits,
                timeout,
                cancel,
            })
        };

    let def = DriverLimits::default();
    let no_cancel = || Arc::new(AtomicBool::new(false));
    assert_eq!(
        run_mode("jsonl_error", def, Duration::from_secs(5), no_cancel())
            .unwrap_err()
            .code,
        AdapterErrorCode::ProcessFailed
    );
    assert_eq!(
        run_mode(
            "jsonl_double_final",
            def,
            Duration::from_secs(5),
            no_cancel()
        )
        .unwrap_err()
        .code,
        AdapterErrorCode::ProtocolError
    );
    assert_eq!(
        run_mode(
            "jsonl_eof_no_final",
            def,
            Duration::from_secs(5),
            no_cancel()
        )
        .unwrap_err()
        .code,
        AdapterErrorCode::ProtocolError
    );
    assert_eq!(
        run_mode(
            "jsonl_nonzero_after_result",
            def,
            Duration::from_secs(5),
            no_cancel()
        )
        .unwrap_err()
        .code,
        AdapterErrorCode::ProcessFailed
    );
    assert_eq!(
        run_mode("jsonl_malformed", def, Duration::from_secs(5), no_cancel())
            .unwrap_err()
            .code,
        AdapterErrorCode::ProtocolError
    );
    assert_eq!(
        run_mode(
            "jsonl_missing_field",
            def,
            Duration::from_secs(5),
            no_cancel()
        )
        .unwrap_err()
        .code,
        AdapterErrorCode::ProtocolError
    );

    // Line limit enforced strictly before newline.
    let small_line = DriverLimits {
        max_line_bytes: 16 * 1024,
        max_stdout_bytes: 10 * 1024 * 1024,
        max_stderr_tail_bytes: 4096,
    };
    assert_eq!(
        run_mode(
            "jsonl_huge_line_no_nl",
            small_line,
            Duration::from_secs(5),
            no_cancel()
        )
        .unwrap_err()
        .code,
        AdapterErrorCode::OutputLimit
    );

    // Total stdout limit enforced across multiple lines.
    let small_total = DriverLimits {
        max_line_bytes: 64 * 1024,
        max_stdout_bytes: 64 * 1024,
        max_stderr_tail_bytes: 4096,
    };
    assert_eq!(
        run_mode(
            "jsonl_huge_stdout",
            small_total,
            Duration::from_secs(5),
            no_cancel()
        )
        .unwrap_err()
        .code,
        AdapterErrorCode::OutputLimit
    );

    // Flooded stderr must NOT deadlock or leak into answer.
    let flood_m = parse_manifest_str(
        &serde_json::to_string(&json!({
            "version": 1,
            "id": "flood-cli",
            "label": "Flood",
            "driver": "process",
            "program": worker.to_string_lossy(),
            "args": ["--mode", "text_stderr_flood"],
            "input": "stdin_text",
            "output": {"format": "text"}
        }))
        .unwrap(),
    )
    .unwrap();
    let flood_plan = plan_launch(&flood_m, &BTreeMap::new(), None, &[]).unwrap();
    let flood_out = ProcessDriver::execute(ProcessRunRequest {
        manifest: flood_m,
        plan: flood_plan,
        executable_path: worker.to_path_buf(),
        working_dir: dir.clone(),
        context: ctx("inst", "sess", "req", "turn"),
        prompt_text: "go".to_owned(),
        limits: DriverLimits {
            max_line_bytes: 64 * 1024,
            max_stdout_bytes: 64 * 1024,
            max_stderr_tail_bytes: 1024,
        },
        timeout: Duration::from_secs(5),
        cancel: no_cancel(),
    })
    .unwrap();
    assert_eq!(flood_out.final_text, "OK_AFTER_STDERR");
    assert!(flood_out.stderr_tail.len() <= 1024);
    assert!(flood_out.stderr_tail.ends_with("TAIL_MARKER"));

    // Timeout on unread stdin.
    let to_err = run_mode(
        "hang_unread_stdin",
        def,
        Duration::from_millis(120),
        no_cancel(),
    )
    .unwrap_err();
    assert_eq!(to_err.code, AdapterErrorCode::Timeout);
    assert!(to_err.uncertain_outcome);

    // Explicit cancel kills hung child promptly.
    let flag = Arc::new(AtomicBool::new(false));
    let flag_setter = Arc::clone(&flag);
    std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(80));
        flag_setter.store(true, Ordering::SeqCst);
    });
    let cancel_err = run_mode("hang_unread_stdin", def, Duration::from_secs(10), flag).unwrap_err();
    assert_eq!(cancel_err.code, AdapterErrorCode::Cancelled);

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a6_resume_scope_terminal_and_capability_guards() {
    let manifest = parse_manifest_str(
        &serde_json::to_string(&jsonl_a_manifest(
            "example-cli",
            vec![
                json!({"option": "model", "flag": "--model"}),
                json!({"option": "effort", "flag": "--effort"}),
            ],
        ))
        .unwrap(),
    )
    .unwrap();

    // native_session_id rejected as regular option.
    let mut bad_opt = BTreeMap::new();
    bad_opt.insert("native_session_id".to_owned(), "nat-1".to_owned());
    assert_eq!(
        plan_launch(&manifest, &bad_opt, None, &[])
            .unwrap_err()
            .code,
        AdapterErrorCode::InvalidOption
    );

    // Foreign scope rejected.
    let scope = SessionScope {
        project_id: "proj-a".to_owned(),
        profile_id: "prof-a".to_owned(),
        session_id: "sess-a".to_owned(),
    };
    let foreign = ResumeContext {
        adapter_id: "profile-a".to_owned(),
        project_id: "proj-b".to_owned(),
        profile_id: "prof-a".to_owned(),
        session_id: "sess-a".to_owned(),
        native_session_id: "nat-99".to_owned(),
        authorized: true,
    };
    assert_eq!(
        plan_launch(&manifest, &BTreeMap::new(), Some((&foreign, &scope)), &[])
            .unwrap_err()
            .code,
        AdapterErrorCode::UnsupportedCapability
    );

    // Matching authorized context appends resume flag + native id at end.
    let valid_ctx = ResumeContext {
        project_id: "proj-a".to_owned(),
        ..foreign
    };
    let plan = plan_launch(&manifest, &BTreeMap::new(), Some((&valid_ctx, &scope)), &[]).unwrap();
    assert!(plan.resume_applied);
    assert_eq!(&plan.args[plan.args.len() - 2..], &["--resume", "nat-99"]);

    // Policy capabilities cannot be requested from any manifest.
    for cap in [
        RequestedCapability::Wake,
        RequestedCapability::WriteRights,
        RequestedCapability::LeaderAuthority,
        RequestedCapability::ForeignSessionResume,
    ] {
        assert_eq!(
            plan_launch(&manifest, &BTreeMap::new(), None, &[cap])
                .unwrap_err()
                .code,
            AdapterErrorCode::UnsupportedCapability
        );
    }

    // Terminal manifest only plans and rejects auto_send & ProcessDriver execution.
    let term_path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("examples")
        .join("adapters")
        .join("example-terminal.json");
    let term_m = load_manifest_from_path(&term_path).unwrap();
    assert_eq!(term_m.driver, DriverKind::Terminal);
    assert_eq!(
        plan_launch(
            &term_m,
            &BTreeMap::new(),
            None,
            &[RequestedCapability::AutoSend]
        )
        .unwrap_err()
        .code,
        AdapterErrorCode::UnsupportedCapability
    );
    let term_plan = plan_launch(&term_m, &BTreeMap::new(), None, &[]).unwrap();
    assert!(!term_plan.auto_send);
    assert!(!term_plan.executed);
}

fn count_launches(path: &Path) -> usize {
    match std::fs::read_to_string(path) {
        Ok(s) => s.lines().count(),
        Err(_) => 0,
    }
}

#[test]
fn a_r1_precancelled_request_never_spawns_and_has_no_uncertain_outcome() {
    let dir = temp_dir("a-r1");
    let worker = compiled_worker_exe();
    let marker = dir.join("should-not-exist.marker");
    let count_file = dir.join("launches.log");

    let manifest = parse_manifest_str(
        &serde_json::to_string(&jsonl_a_manifest(
            &worker.to_string_lossy(),
            vec![
                json!("--marker"),
                json!(marker.to_string_lossy()),
                json!("--count-file"),
                json!(count_file.to_string_lossy()),
                json!({"option": "model", "flag": "--model"}),
                json!({"option": "effort", "flag": "--effort"}),
            ],
        ))
        .unwrap(),
    )
    .unwrap();
    let plan = plan_launch(&manifest, &BTreeMap::new(), None, &[]).unwrap();

    let spawns = AtomicUsize::new(0);
    let precancelled = Arc::new(AtomicBool::new(true));
    let err = ProcessDriver::execute_with_spawn_counter(
        ProcessRunRequest {
            manifest,
            plan,
            executable_path: worker.to_path_buf(),
            working_dir: dir.clone(),
            context: ctx("inst-r1", "sess-r1", "req-r1", "turn-1"),
            prompt_text: "must never be sent".to_owned(),
            limits: DriverLimits::default(),
            timeout: Duration::from_secs(5),
            cancel: precancelled,
        },
        &spawns,
    )
    .unwrap_err();
    assert_eq!(
        spawns.load(Ordering::SeqCst),
        0,
        "spawn counter must stay 0 when pre-cancelled"
    );

    assert_eq!(err.code, AdapterErrorCode::Cancelled);
    assert!(
        !err.uncertain_outcome,
        "pre-cancelled request must not report uncertain_outcome"
    );
    assert!(
        !marker.exists(),
        "pre-cancelled request must not spawn worker"
    );
    assert_eq!(
        count_launches(&count_file),
        0,
        "pre-cancelled request must produce zero worker launches"
    );

    // Active cancellation after the worker observes real stdin input reports uncertain_outcome.
    let ready_file = dir.join("worker.ready");
    let active_manifest = parse_manifest_str(
        &serde_json::to_string(&jsonl_a_manifest(
            &worker.to_string_lossy(),
            vec![
                json!("--count-file"),
                json!(count_file.to_string_lossy()),
                json!("--ready-file"),
                json!(ready_file.to_string_lossy()),
                json!({"option": "model", "flag": "--model"}),
                json!({"option": "effort", "flag": "--effort"}),
            ],
        ))
        .unwrap()
        .replace("jsonl_a", "wait_after_input"),
    )
    .unwrap();
    let active_plan = plan_launch(&active_manifest, &BTreeMap::new(), None, &[]).unwrap();
    let active_spawns = AtomicUsize::new(0);
    let cancel_flag = Arc::new(AtomicBool::new(false));
    let cancel_setter = Arc::clone(&cancel_flag);
    let done = Arc::new(AtomicBool::new(false));
    let done_watcher = Arc::clone(&done);
    let ready_watch = ready_file.clone();
    let helper = std::thread::spawn(move || -> Result<(), &'static str> {
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while !done_watcher.load(Ordering::SeqCst) {
            if ready_watch.exists() {
                cancel_setter.store(true, Ordering::SeqCst);
                return Ok(());
            }
            if std::time::Instant::now() >= deadline {
                // Cancel so the child is still reaped cleanly even when setup times out.
                cancel_setter.store(true, Ordering::SeqCst);
                return Err("readiness marker did not arrive within 5s");
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        Err("execution finished before readiness marker arrived")
    });
    let active_err = ProcessDriver::execute_with_spawn_counter(
        ProcessRunRequest {
            manifest: active_manifest,
            plan: active_plan,
            executable_path: worker.to_path_buf(),
            working_dir: dir.clone(),
            context: ctx("inst-r1-act", "sess-r1", "req-r1-act", "turn-2"),
            prompt_text: "active cancel payload".to_owned(),
            limits: DriverLimits::default(),
            timeout: Duration::from_secs(10),
            cancel: cancel_flag,
        },
        &active_spawns,
    )
    .unwrap_err();
    done.store(true, Ordering::SeqCst);
    helper
        .join()
        .expect("readiness helper panicked")
        .expect("worker readiness must arrive before cancellation");
    assert_eq!(active_err.code, AdapterErrorCode::Cancelled);
    assert!(active_err.uncertain_outcome);
    assert_eq!(active_spawns.load(Ordering::SeqCst), 1);
    assert_eq!(count_launches(&count_file), 1);

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_r2_incomplete_stdin_delivery_with_zero_exit_is_rejected() {
    let dir = temp_dir("a-r2");
    let worker = compiled_worker_exe();
    let secret = "SECRET_PROMPT_SENTINEL_A_R2";
    let large_prompt = format!("{secret}\n{}", "P".repeat(512 * 1024));

    // JSONL worker reads only 64 bytes, emits valid result, exits 0.
    let jsonl_count = dir.join("jsonl_launches.log");
    let jsonl_m = parse_manifest_str(
        &serde_json::to_string(&jsonl_a_manifest(
            &worker.to_string_lossy(),
            vec![
                json!("--count-file"),
                json!(jsonl_count.to_string_lossy()),
                json!({"option": "model", "flag": "--model"}),
                json!({"option": "effort", "flag": "--effort"}),
            ],
        ))
        .unwrap()
        .replace("jsonl_a", "early_close_stdin_jsonl"),
    )
    .unwrap();
    let jsonl_plan = plan_launch(&jsonl_m, &BTreeMap::new(), None, &[]).unwrap();
    let jsonl_spawns = AtomicUsize::new(0);
    let jsonl_err = ProcessDriver::execute_with_spawn_counter(
        ProcessRunRequest {
            manifest: jsonl_m,
            plan: jsonl_plan,
            executable_path: worker.to_path_buf(),
            working_dir: dir.clone(),
            context: ctx("inst-r2-j", "sess-r2", "req-r2-j", "turn-1"),
            prompt_text: large_prompt.clone(),
            limits: DriverLimits::default(),
            timeout: Duration::from_secs(5),
            cancel: Arc::new(AtomicBool::new(false)),
        },
        &jsonl_spawns,
    )
    .expect_err("incomplete stdin delivery must not succeed for jsonl");
    assert_eq!(jsonl_spawns.load(Ordering::SeqCst), 1);
    assert_eq!(jsonl_err.code, AdapterErrorCode::IoError);
    assert!(jsonl_err.uncertain_outcome);
    assert!(!jsonl_err.message.contains(secret));
    assert_eq!(count_launches(&jsonl_count), 1);

    // Plain text worker reads only 64 bytes, emits valid output, exits 0.
    let text_count = dir.join("text_launches.log");
    let text_m = parse_manifest_str(
        &serde_json::to_string(&json!({
            "version": 1,
            "id": "early-text",
            "label": "Early Text",
            "driver": "process",
            "program": worker.to_string_lossy(),
            "args": [
                "--mode",
                "early_close_stdin_text",
                "--count-file",
                text_count.to_string_lossy()
            ],
            "input": "stdin_text",
            "output": {"format": "text"}
        }))
        .unwrap(),
    )
    .unwrap();
    let text_plan = plan_launch(&text_m, &BTreeMap::new(), None, &[]).unwrap();
    let text_spawns = AtomicUsize::new(0);
    let text_err = ProcessDriver::execute_with_spawn_counter(
        ProcessRunRequest {
            manifest: text_m,
            plan: text_plan,
            executable_path: worker.to_path_buf(),
            working_dir: dir.clone(),
            context: ctx("inst-r2-t", "sess-r2", "req-r2-t", "turn-2"),
            prompt_text: large_prompt,
            limits: DriverLimits::default(),
            timeout: Duration::from_secs(5),
            cancel: Arc::new(AtomicBool::new(false)),
        },
        &text_spawns,
    )
    .expect_err("incomplete stdin delivery must not succeed for text");
    assert_eq!(text_spawns.load(Ordering::SeqCst), 1);
    assert_eq!(text_err.code, AdapterErrorCode::IoError);
    assert!(text_err.uncertain_outcome);
    assert!(!text_err.message.contains(secret));
    assert_eq!(count_launches(&text_count), 1);

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_r3_fatal_protocol_error_reaps_living_worker_promptly() {
    let dir = temp_dir("a-r3");
    let worker = compiled_worker_exe();
    let count_file = dir.join("launches.log");

    let manifest = parse_manifest_str(
        &serde_json::to_string(&jsonl_a_manifest(
            &worker.to_string_lossy(),
            vec![
                json!("--count-file"),
                json!(count_file.to_string_lossy()),
                json!({"option": "model", "flag": "--model"}),
                json!({"option": "effort", "flag": "--effort"}),
            ],
        ))
        .unwrap()
        .replace("jsonl_a", "jsonl_malformed_hang"),
    )
    .unwrap();
    let plan = plan_launch(&manifest, &BTreeMap::new(), None, &[]).unwrap();

    let spawns = AtomicUsize::new(0);
    let start = std::time::Instant::now();
    let err = ProcessDriver::execute_with_spawn_counter(
        ProcessRunRequest {
            manifest,
            plan,
            executable_path: worker.to_path_buf(),
            working_dir: dir.clone(),
            context: ctx("inst-r3", "sess-r3", "req-r3", "turn-1"),
            prompt_text: "trigger malformed line".to_owned(),
            limits: DriverLimits::default(),
            timeout: Duration::from_secs(5),
            cancel: Arc::new(AtomicBool::new(false)),
        },
        &spawns,
    )
    .unwrap_err();
    assert_eq!(spawns.load(Ordering::SeqCst), 1);
    let elapsed = start.elapsed();

    assert_eq!(err.code, AdapterErrorCode::ProtocolError);
    assert!(
        elapsed < Duration::from_secs(2),
        "fatal protocol error must reap living worker promptly, took {elapsed:?}"
    );
    assert_eq!(count_launches(&count_file), 1);

    let _ = std::fs::remove_dir_all(&dir);
}
