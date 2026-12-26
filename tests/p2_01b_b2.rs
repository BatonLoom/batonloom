use batonloom::ipc::{FrameReader, LocalStream, read_invite_file_verified, write_frame};
use serde_json::{Value, json};
use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

static TEMP_COUNTER: AtomicU64 = AtomicU64::new(1);

struct TempDir(PathBuf);

impl TempDir {
    fn new(prefix: &str) -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let id = TEMP_COUNTER.fetch_add(1, Ordering::SeqCst);
        let path = std::env::temp_dir().join(format!("batonloom-{prefix}-{nanos}-{id}"));
        Self(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

struct DaemonProc {
    child: Child,
    stdin: Option<ChildStdin>,
    stdout: BufReader<ChildStdout>,
    daemon_generation: u64,
}

impl DaemonProc {
    fn spawn(state_dir: &Path, extra_args: &[&str]) -> Self {
        let exe = env!("CARGO_BIN_EXE_batonloom");
        let mut cmd = Command::new(exe);
        cmd.args([
            "daemon",
            "serve",
            "--state-dir",
            &state_dir.to_string_lossy(),
            "--control-stdio",
        ])
        .args(extra_args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
        let mut child = cmd.spawn().expect("spawn daemon serve");
        let stdin = child.stdin.take().expect("daemon stdin");
        let mut stdout = BufReader::new(child.stdout.take().expect("daemon stdout"));
        let mut line = String::new();
        stdout.read_line(&mut line).expect("read daemon ready line");
        let ready: Value = serde_json::from_str(&line).expect("parse ready frame");
        assert_eq!(ready.get("event").and_then(Value::as_str), Some("ready"));
        let daemon_generation = ready
            .get("daemon_generation")
            .and_then(Value::as_u64)
            .expect("daemon_generation");
        Self {
            child,
            stdin: Some(stdin),
            stdout,
            daemon_generation,
        }
    }

    fn ctl(&mut self, frame: Value) -> Value {
        let mut w = self.stdin.take().expect("daemon stdin");
        write_frame(&mut w, &frame).expect("write ctl frame");
        self.stdin = Some(w);
        let mut line = String::new();
        self.stdout.read_line(&mut line).expect("read ctl reply");
        serde_json::from_str(&line).expect("parse ctl reply")
    }

    fn shutdown(mut self) {
        let resp = self.ctl(json!({"v":1,"id":"sd","op":"shutdown"}));
        assert_eq!(resp.get("ok").and_then(Value::as_bool), Some(true));
        self.stdin.take();
        let status = self.child.wait().expect("wait daemon exit");
        assert!(status.success(), "daemon exited with {status}");
    }

    fn kill_now(mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Drop for DaemonProc {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn participant_sid(created: &Value, alias: &str) -> String {
    created["result"]["participants"]
        .as_array()
        .expect("participants array")
        .iter()
        .find(|e| e[0].as_str() == Some(alias))
        .expect("participant alias")[1]
        .as_str()
        .expect("session_id string")
        .to_owned()
}
fn ipc_connect(state_dir: &Path) -> (FrameReader<impl Read>, impl Write) {
    let (stream, _meta) = LocalStream::connect(state_dir).expect("connect daemon pipe");
    let (reader, writer, _shutdown) = stream.split();
    (FrameReader::new(reader), writer)
}

fn ipc_call(fr: &mut FrameReader<impl Read>, w: &mut impl Write, frame: Value) -> Value {
    write_frame(w, &frame).expect("write ipc frame");
    fr.read_json()
        .expect("read ipc reply")
        .expect("reply frame")
}

#[test]
fn b08_b07_invites_peer_checks_revocation_and_second_daemon_refusal() {
    let dir = TempDir::new("b2-auth");
    let mut daemon = DaemonProc::spawn(dir.path(), &["--invite-ttl-ms", "400"]);
    let gen1 = daemon.daemon_generation;

    // Second daemon serve must refuse without opening SQLite or touching live endpoint.
    let exe = env!("CARGO_BIN_EXE_batonloom");
    let second = Command::new(exe)
        .args([
            "daemon",
            "serve",
            "--state-dir",
            &dir.path().to_string_lossy(),
            "--control-stdio",
        ])
        .output()
        .expect("run second daemon serve");
    assert!(!second.status.success());
    let stderr = String::from_utf8_lossy(&second.stderr);
    assert!(
        stderr.contains("already running") || stderr.contains("daemon status"),
        "unexpected stderr: {stderr}"
    );

    // Passive daemon status succeeds without credentials.
    let status_out = Command::new(exe)
        .args([
            "daemon",
            "status",
            "--state-dir",
            &dir.path().to_string_lossy(),
        ])
        .output()
        .expect("run daemon status");
    assert!(status_out.status.success());
    let status_json: Value = serde_json::from_slice(&status_out.stdout).expect("parse status");
    assert_eq!(status_json["ready"], true);
    assert_eq!(status_json["daemon_generation"], gen1);
    assert_eq!(status_json["daemon_model_dispatches"], 0);

    // Create run and issue leader invite (operator secret never returned).
    let created = daemon.ctl(json!({
        "v": 1, "id": "c1", "protocol": "0.1", "request_id": "cr-1",
        "op": "create_run",
        "args": {
            "project_id": "p1",
            "goal": "Check B2 auth",
            "participants": ["lead", "work"],
            "leader": "lead",
            "edges": [["lead", "work"]]
        }
    }));
    assert_eq!(created["ok"], true);
    let run_id = created["result"]["run_id"].as_str().unwrap().to_owned();
    let lead_sid = participant_sid(&created, "lead");
    let work_sid = participant_sid(&created, "work");

    let inv1 = daemon.ctl(json!({
        "v": 1, "id": "c2", "protocol": "0.1", "request_id": "inv-r1",
        "op": "issue_invite",
        "args": { "project_id": "p1", "run_id": run_id, "session_id": lead_sid }
    }));
    assert_eq!(inv1["ok"], true);
    assert!(inv1["result"].get("secret").is_none());
    let inv1_path = PathBuf::from(inv1["result"]["invite_file"].as_str().unwrap());
    let inv1_payload = read_invite_file_verified(&inv1_path).expect("read invite file");

    // Idempotent invite request returns same path while valid.
    let inv1_dup = daemon.ctl(json!({
        "v": 1, "id": "c3", "protocol": "0.1", "request_id": "inv-r1",
        "op": "issue_invite",
        "args": { "project_id": "p1", "run_id": run_id, "session_id": lead_sid }
    }));
    assert_eq!(
        inv1_dup["result"]["invite_file"],
        inv1["result"]["invite_file"]
    );

    // Reject unauthenticated op before join.
    {
        let (mut fr, mut w) = ipc_connect(dir.path());
        let resp = ipc_call(
            &mut fr,
            &mut w,
            json!({"v":1,"id":"u1","op":"session_list"}),
        );
        assert_eq!(resp["ok"], false);
        assert_eq!(resp["error"]["code"], "UNAUTHORIZED");
    }

    // Valid join succeeds and deletes invite file.
    let (mut lead_r, mut lead_w) = ipc_connect(dir.path());
    let join_ok = ipc_call(
        &mut lead_r,
        &mut lead_w,
        json!({
            "v": 1, "id": "j1", "op": "join",
            "args": {
                "invite_id": inv1_payload.invite_id,
                "daemon_generation": inv1_payload.daemon_generation,
                "mode": inv1_payload.mode,
                "secret": inv1_payload.secret
            }
        }),
    );
    assert_eq!(join_ok["ok"], true);
    assert_eq!(join_ok["result"]["role"], "leader");
    assert!(!inv1_path.exists(), "consumed invite file must be removed");

    // Replay of consumed invite fails closed.
    {
        let (mut fr, mut w) = ipc_connect(dir.path());
        let replay = ipc_call(
            &mut fr,
            &mut w,
            json!({
                "v": 1, "id": "j2", "op": "join",
                "args": {
                    "invite_id": inv1_payload.invite_id,
                    "daemon_generation": inv1_payload.daemon_generation,
                    "mode": inv1_payload.mode,
                    "secret": inv1_payload.secret
                }
            }),
        );
        assert_eq!(replay["ok"], false);
        assert_eq!(replay["error"]["code"], "UNAUTHORIZED");
    }

    // Re-issuing consumed invite request_id fails.
    let reissue = daemon.ctl(json!({
        "v": 1, "id": "c4", "protocol": "0.1", "request_id": "inv-r1",
        "op": "issue_invite",
        "args": { "project_id": "p1", "run_id": run_id, "session_id": lead_sid }
    }));
    assert_eq!(reissue["ok"], false);

    // Caller-supplied sender/role/project_id/command rejected (B07).
    let spoof = ipc_call(
        &mut lead_r,
        &mut lead_w,
        json!({"v":1,"id":"s1","op":"session_list","args":{"project_id":"other"}}),
    );
    assert_eq!(spoof["ok"], false);
    assert_eq!(spoof["error"]["code"], "POLICY_DENIED");

    let switch = ipc_call(
        &mut lead_r,
        &mut lead_w,
        json!({"v":1,"id":"s2","op":"switch_leader","args":{}}),
    );
    assert_eq!(switch["ok"], false);
    assert_eq!(switch["error"]["code"], "POLICY_DENIED");

    // Expired invite fails closed.
    let inv_exp = daemon.ctl(json!({
        "v": 1, "id": "c5", "protocol": "0.1", "request_id": "inv-exp",
        "op": "issue_invite",
        "args": { "project_id": "p1", "run_id": run_id, "session_id": work_sid }
    }));
    let exp_path = PathBuf::from(inv_exp["result"]["invite_file"].as_str().unwrap());
    let exp_payload = read_invite_file_verified(&exp_path).expect("read expiring invite");
    std::thread::sleep(Duration::from_millis(500));
    {
        let (mut fr, mut w) = ipc_connect(dir.path());
        let resp = ipc_call(
            &mut fr,
            &mut w,
            json!({
                "v": 1, "id": "je", "op": "join",
                "args": {
                    "invite_id": exp_payload.invite_id,
                    "daemon_generation": exp_payload.daemon_generation,
                    "mode": exp_payload.mode,
                    "secret": exp_payload.secret
                }
            }),
        );
        assert_eq!(resp["ok"], false);
        assert_eq!(resp["error"]["code"], "UNAUTHORIZED");
    }

    // Revoke fences live leader connection.
    let rev = daemon.ctl(json!({
        "v": 1, "id": "c6", "protocol": "0.1", "request_id": "rev-1", "op": "revoke_connection",
        "args": { "project_id": "p1", "run_id": run_id, "session_id": lead_sid }
    }));
    assert_eq!(rev["ok"], true);
    let _ = write_frame(
        &mut lead_w,
        &json!({"v":1,"id":"after-rev","op":"session_list"}),
    );
    let after = lead_r.read_json();
    assert!(
        matches!(after, Ok(None) | Err(_)) || matches!(after, Ok(Some(ref v)) if v["ok"] == false),
        "revoked connection must be fenced, got: {after:?}"
    );

    // Prepare an invite from gen1, kill daemon, restart as gen2 -> old invite fails.
    let inv_old = daemon.ctl(json!({
        "v": 1, "id": "c7", "protocol": "0.1", "request_id": "inv-old",
        "op": "issue_invite",
        "args": { "project_id": "p1", "run_id": run_id, "session_id": work_sid }
    }));
    let old_path = PathBuf::from(inv_old["result"]["invite_file"].as_str().unwrap());
    let old_payload = read_invite_file_verified(&old_path).expect("read old invite");
    daemon.kill_now();

    let daemon2 = DaemonProc::spawn(dir.path(), &[]);
    assert!(daemon2.daemon_generation > gen1);
    {
        let (mut fr, mut w) = ipc_connect(dir.path());
        let resp = ipc_call(
            &mut fr,
            &mut w,
            json!({
                "v": 1, "id": "jo", "op": "join",
                "args": {
                    "invite_id": old_payload.invite_id,
                    "daemon_generation": old_payload.daemon_generation,
                    "mode": old_payload.mode,
                    "secret": old_payload.secret
                }
            }),
        );
        assert_eq!(resp["ok"], false);
        assert_eq!(resp["error"]["code"], "UNAUTHORIZED");
    }
    daemon2.shutdown();
}

#[test]
fn b10_b13_framing_guards_and_bounded_shutdown() {
    let dir = TempDir::new("b2-frame");
    let daemon = DaemonProc::spawn(dir.path(), &[]);

    // Malformed JSON, duplicate keys, invalid UTF-8, and oversized frame before LF.
    {
        let (stream, _) = LocalStream::connect(dir.path()).expect("connect");
        let (r, mut w, _s) = stream.split();
        let mut fr = FrameReader::new(r);
        w.write_all(b"{\"v\":1,\"v\":1,\"id\":\"d\",\"op\":\"status\"}\n")
            .unwrap();
        w.flush().unwrap();
        let resp = fr.read_json().unwrap().unwrap();
        assert_eq!(resp["ok"], false);
        assert!(
            resp["error"]["message"]
                .as_str()
                .unwrap()
                .contains("duplicate")
        );
    }
    {
        let (stream, _) = LocalStream::connect(dir.path()).expect("connect");
        let (r, mut w, _s) = stream.split();
        let mut fr = FrameReader::new(r);
        w.write_all(&[0xff, 0xfe, b'\n']).unwrap();
        w.flush().unwrap();
        let resp = fr.read_json().unwrap().unwrap();
        assert_eq!(resp["ok"], false);
    }
    {
        let (stream, _) = LocalStream::connect(dir.path()).expect("connect");
        let (r, mut w, _s) = stream.split();
        let mut fr = FrameReader::new(r);
        // Send > 256 KiB WITHOUT any LF.
        let big = vec![b'a'; 256 * 1024 + 32];
        let _ = w.write_all(&big);
        let _ = w.flush();
        let resp = fr.read_json().unwrap().unwrap();
        assert_eq!(resp["ok"], false);
        assert!(
            resp["error"]["message"]
                .as_str()
                .unwrap()
                .contains("maximum length")
        );
    }

    // CRLF + split UTF-8 frame still accepted cleanly.
    {
        let (stream, _) = LocalStream::connect(dir.path()).expect("connect");
        let (r, mut w, _s) = stream.split();
        let mut fr = FrameReader::new(r);
        let frame = b"{\"v\":1,\"id\":\"sp\",\"op\":\"status\"}\r\n";
        w.write_all(&frame[..10]).unwrap();
        w.flush().unwrap();
        std::thread::sleep(Duration::from_millis(20));
        w.write_all(&frame[10..]).unwrap();
        w.flush().unwrap();
        let resp = fr.read_json().unwrap().unwrap();
        assert_eq!(resp["ok"], true);
        assert_eq!(resp["result"]["ready"], true);
    }

    // Daemon remains healthy and shuts down cleanly within bounded time.
    let start = std::time::Instant::now();
    daemon.shutdown();
    assert!(
        start.elapsed() < Duration::from_secs(3),
        "shutdown took too long: {:?}",
        start.elapsed()
    );
    assert!(!dir.path().join("endpoint.json").exists());
}
