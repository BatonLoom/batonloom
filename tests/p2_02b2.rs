//! Team tools inside managed sessions and links between turns and task attempts.

use batonloom::ipc::OperatorClient;
use serde_json::{Value, json};
use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const CONFIG: &str = ".agents/mcp_config.json";
static SEQ: AtomicU64 = AtomicU64::new(1);

struct TempDir(PathBuf);

impl TempDir {
    fn new(prefix: &str) -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "batonloom-p202b2-{prefix}-{nanos}-{}",
            SEQ.fetch_add(1, Ordering::SeqCst)
        ));
        fs::create_dir_all(&path).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&path, fs::Permissions::from_mode(0o700)).unwrap();
        }
        Self(path)
    }

    fn dir(&self, name: &str) -> PathBuf {
        let p = self.0.join(name);
        fs::create_dir_all(&p).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&p, fs::Permissions::from_mode(0o700)).unwrap();
        }
        p
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn worker_exe() -> PathBuf {
    static BIN: OnceLock<PathBuf> = OnceLock::new();
    BIN.get_or_init(|| {
        let dir = std::env::temp_dir().join(format!("batonloom-p202b2-bin-{}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        let exe = dir.join(if cfg!(windows) {
            "test_cli_worker.exe"
        } else {
            "test_cli_worker"
        });
        let ok = Command::new("rustc")
            .args([
                "--edition=2024",
                "-O",
                "tests/support/test_cli_worker.rs",
                "-o",
            ])
            .arg(&exe)
            .current_dir(env!("CARGO_MANIFEST_DIR"))
            .status()
            .unwrap()
            .success();
        assert!(ok);
        exe
    })
    .clone()
}

fn git(dir: &Path, args: &[&str]) {
    let out = Command::new("git")
        .args([
            "-c",
            "user.name=T",
            "-c",
            "user.email=t@example.invalid",
            "-c",
            "commit.gpgsign=false",
        ])
        .args(args)
        .current_dir(dir)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
}

struct Daemon(Child, PathBuf);

impl Daemon {
    fn start(state: &Path) -> (Self, OperatorClient) {
        let child = Command::new(env!("CARGO_BIN_EXE_batonloom"))
            .args(["daemon", "serve", "--operator-ipc", "--state-dir"])
            .arg(state)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let daemon = Self(child, state.to_owned());
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            if let Ok(op) = OperatorClient::connect(state) {
                return (daemon, op);
            }
            assert!(Instant::now() < deadline, "daemon did not start");
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    fn kill(mut self) {
        self.0.kill().unwrap();
        self.0.wait().unwrap();
    }
}

impl Drop for Daemon {
    fn drop(&mut self) {
        if let Ok(mut op) = OperatorClient::connect(&self.1) {
            let _ = op.call("shutdown", json!({}));
        }
        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline {
            if matches!(self.0.try_wait(), Ok(Some(_))) {
                return;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

struct Fixture {
    tmp: TempDir,
    repo: PathBuf,
    state: PathBuf,
    grants: Value,
}

fn manifest(id: &str, team_tools: bool) -> String {
    let mut m = json!({
        "version": 1, "id": id, "label": "Team CLI", "driver": "process",
        "program": "test-cli-worker",
        "args": ["--mode", "jsonl_team_relay"],
        "options": [],
        "input": "stdin_text",
        "output": {
            "format": "jsonl", "event": "/type",
            "map": {"token": "delta", "final": "result", "failed": "error"},
            "text": "/data/text", "session": "/data/id"
        }
    });
    if team_tools {
        m["team_tools"] = json!("agents_mcp_config");
    }
    m.to_string()
}

fn setup(name: &str) -> (Fixture, Daemon, OperatorClient) {
    let tmp = TempDir::new(name);
    let (repo, state) = (tmp.dir("repo"), tmp.dir("state"));
    fs::write(repo.join("tracked.txt"), "base\n").unwrap();
    git(&repo, &["init", "-q"]);
    git(&repo, &["add", "."]);
    git(&repo, &["commit", "-qm", "base"]);
    let (daemon, mut op) = Daemon::start(&state);
    let mut grants = json!({});
    for (id, tools) in [("team-cli", true), ("plain-cli", false)] {
        let imported = op
            .call(
                "import_adapter",
                json!({ "manifest_json": manifest(id, tools), "source_label": "t" }),
            )
            .unwrap();
        let grant = op
            .call(
                "grant_trust",
                json!({
                    "adapter_id": id, "manifest_digest": imported["manifest_digest"],
                    "executable_path": worker_exe(), "working_dir": repo,
                    "permission_scope": "read_only"
                }),
            )
            .unwrap();
        op.call(
            "create_profile",
            json!({ "profile_id": format!("p-{id}"), "adapter_id": id, "label": id, "options": {} }),
        )
        .unwrap();
        grants[id] = grant["grant_id"].clone();
    }
    (
        Fixture {
            tmp,
            repo,
            state,
            grants,
        },
        daemon,
        op,
    )
}

impl Fixture {
    /// Returns the managed session ID and its working copy (empty without isolation).
    fn session(&self, op: &mut OperatorClient, adapter: &str, worktree: bool) -> (String, PathBuf) {
        let s = op
            .call(
                "create_session",
                json!({
                    "project_id": "proj", "label": "", "adapter_id": adapter,
                    "profile_id": format!("p-{adapter}"), "profile_version": 1,
                    "trust_grant_id": self.grants[adapter], "working_dir": self.repo,
                    "permission_scope": "read_only", "use_git_worktree": worktree
                }),
            )
            .unwrap();
        (
            s["session_id"].as_str().unwrap().to_owned(),
            PathBuf::from(
                s["metadata"]["isolation"]["worktree_dir"]
                    .as_str()
                    .unwrap_or(""),
            ),
        )
    }
}

/// Returns `(run_id, leader, worker)`.
fn create_run(op: &mut OperatorClient, project: &str) -> (String, String, String) {
    let run = op
        .call(
            "create_run",
            json!({
                "request_id": format!("run-{project}-{}", SEQ.fetch_add(1, Ordering::SeqCst)),
                "project_id": project, "goal": "Team goal", "leader": "L",
                "participants": ["L", "W"], "edges": [["L", "W"]]
            }),
        )
        .unwrap();
    let id = |alias: &str| {
        run["participants"]
            .as_array()
            .unwrap()
            .iter()
            .find(|p| p[0] == alias)
            .unwrap()[1]
            .as_str()
            .unwrap()
            .to_owned()
    };
    (run["run_id"].as_str().unwrap().to_owned(), id("L"), id("W"))
}

fn bind(op: &mut OperatorClient, sid: &str, run: &str, who: &str) -> anyhow::Result<Value> {
    op.call(
        "bind_team_participant",
        json!({ "session_id": sid, "run_id": run, "participant_id": who }),
    )
}

fn send(op: &mut OperatorClient, sid: &str, prompt: &str) -> String {
    op.call(
        "send_message",
        json!({
            "session_id": sid, "prompt_text": prompt,
            "client_msg_id": format!("m-{}", SEQ.fetch_add(1, Ordering::SeqCst))
        }),
    )
    .unwrap()["turn_id"]
        .as_str()
        .unwrap()
        .to_owned()
}

fn wait_turn(op: &mut OperatorClient, sid: &str, tid: &str) -> Value {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let turns = op.call("list_turns", json!({ "session_id": sid })).unwrap();
        let t = turns
            .as_array()
            .unwrap()
            .iter()
            .find(|t| t["turn_id"] == tid)
            .unwrap()
            .clone();
        if matches!(
            t["state"].as_str().unwrap(),
            "completed" | "failed" | "cancelled" | "indeterminate"
        ) {
            return t;
        }
        assert!(Instant::now() < deadline, "turn did not finish: {t}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn links(op: &mut OperatorClient, args: Value) -> Vec<Value> {
    op.call("list_task_turns", args)
        .unwrap()
        .as_array()
        .unwrap()
        .clone()
}

trait Mcp {
    fn rpc(&mut self, method: &str, params: Value) -> Value;

    fn tool(&mut self, name: &str, args: Value) -> Value {
        let r = self.rpc("tools/call", json!({ "name": name, "arguments": args }));
        assert_eq!(r["result"]["isError"], false, "{r}");
        r["result"]["structuredContent"].clone()
    }

    fn hello(&mut self) -> Vec<String> {
        let r = self.rpc(
            "initialize",
            json!({ "protocolVersion": "2025-11-25", "capabilities": {},
                    "clientInfo": { "name": "t", "version": "1" } }),
        );
        assert_eq!(r["result"]["protocolVersion"], "2025-11-25", "{r}");
        self.rpc("tools/list", json!({}))["result"]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|t| t["name"].as_str().unwrap().to_owned())
            .collect()
    }
}

fn request(id: usize, method: &str, params: Value) -> String {
    let line = json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params });
    if id == 2 {
        // The second message follows `initialize`, so confirm initialization first.
        return format!(
            "{}\n{line}",
            json!({ "jsonrpc": "2.0", "method": "notifications/initialized" })
        );
    }
    line.to_string()
}

/// The MCP client inside the managed CLI process.
struct Relay(PathBuf, usize);

impl Relay {
    fn new(f: &Fixture, name: &str) -> Self {
        Self(f.tmp.dir(name), 0)
    }

    fn config(&self) -> Value {
        serde_json::from_str(&self.wait("config")).unwrap()
    }

    fn wait(&self, name: &str) -> String {
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            if let Ok(s) = fs::read_to_string(self.0.join(name))
                && !s.is_empty()
            {
                return s;
            }
            assert!(Instant::now() < deadline, "no '{name}' from the CLI");
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    fn finish(&self) {
        fs::write(self.0.join("done"), "1").unwrap();
    }
}

impl Mcp for Relay {
    fn rpc(&mut self, method: &str, params: Value) -> Value {
        self.1 += 1;
        let tmp = self.0.join("req-tmp");
        fs::write(&tmp, request(self.1, method, params)).unwrap();
        fs::rename(tmp, self.0.join(format!("req-{}", self.1))).unwrap();
        serde_json::from_str(&self.wait(&format!("resp-{}", self.1))).unwrap()
    }
}

/// An externally attached MCP client.
struct Attached(Child, ChildStdin, BufReader<ChildStdout>, usize);

impl Attached {
    fn start(op: &mut OperatorClient, state: &Path, run: &str, who: &str, mode: &str) -> Self {
        let inv = op
            .call(
                "issue_attach_invite",
                json!({ "project_id": "proj", "run_id": run, "session_id": who, "mode": mode }),
            )
            .unwrap();
        let mut c = Command::new(env!("CARGO_BIN_EXE_batonloom"))
            .args(["mcp", "--state-dir"])
            .arg(state)
            .args(["--invite-file", inv["invite_file"].as_str().unwrap()])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let (i, o) = (c.stdin.take().unwrap(), c.stdout.take().unwrap());
        Self(c, i, BufReader::new(o), 0)
    }
}

impl Mcp for Attached {
    fn rpc(&mut self, method: &str, params: Value) -> Value {
        self.3 += 1;
        writeln!(self.1, "{}", request(self.3, method, params)).unwrap();
        let mut line = String::new();
        self.2.read_line(&mut line).unwrap();
        serde_json::from_str(&line).unwrap()
    }
}

impl Drop for Attached {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn assign(leader: &mut Attached, worker: &str, goal: &str, n: u64) -> String {
    let t = leader.tool(
        "dispatch",
        json!({ "action": "create", "request_id": format!("c{n}"), "leader_epoch": 1, "goal": goal }),
    );
    let id = t["task_id"].as_str().unwrap().to_owned();
    leader.tool(
        "dispatch",
        json!({ "action": "assign", "request_id": format!("a{n}"), "leader_epoch": 1,
                "task_id": id, "expected_revision": 1, "target": worker }),
    );
    id
}

fn claim(cli: &mut Relay, n: u64) -> Value {
    let next = |cli: &mut Relay| {
        cli.tool(
            "task",
            json!({ "action": "wait", "after_seq": 0, "timeout_ms": 3000 }),
        )
    };
    let mut ev = next(cli);
    while ev["offer_id"].is_null() {
        let seen = json!({ "action": "ack", "request_id": format!("ack-{}", ev["event_id"]),
                           "event_id": ev["event_id"], "delivery_seq": ev["delivery_seq"] });
        cli.tool("task", seen);
        ev = next(cli);
    }
    cli.tool(
        "task",
        json!({ "action": "claim", "request_id": format!("cl{n}"), "event_id": ev["event_id"],
                "delivery_seq": ev["delivery_seq"], "task_id": ev["task_id"],
                "offer_id": ev["offer_id"], "expected_revision": ev["revision"] }),
    )
}

#[test]
fn team_turn_claims_submits_and_links_task_to_turn_and_snapshot() {
    let (f, _daemon, mut op) = setup("flow");
    let (run, lead, work) = create_run(&mut op, "proj");
    let (sid, wt) = f.session(&mut op, "team-cli", true);
    let bound = bind(&mut op, &sid, &run, &work).unwrap();
    assert_eq!(bound["team"]["role"], "worker");
    let mut leader = Attached::start(&mut op, &f.state, &run, &lead, "leader");
    leader.hello();
    let task = assign(&mut leader, &work, "Ship it", 1);

    let mut cli = Relay::new(&f, "relay");
    let tid = send(&mut op, &sid, &cli.0.to_string_lossy());
    let config = cli.config();
    let args = config["mcpServers"]["batonloom"]["args"]
        .as_array()
        .unwrap()
        .clone();
    let invite = PathBuf::from(args.last().unwrap().as_str().unwrap());
    let tools = cli.hello();
    assert!(tools.contains(&"task".to_owned()) && !tools.contains(&"dispatch".to_owned()));
    assert!(!invite.exists(), "the invite is single-use");

    // The generated file is not agent work, even while the turn runs.
    let live = op
        .call(
            "diff_worktree",
            json!({ "session_id": sid, "from": "base", "to": "unverified" }),
        )
        .unwrap();
    assert!(wt.join(CONFIG).exists());
    assert!(!live.to_string().contains("mcp_config"), "{live}");

    let c = claim(&mut cli, 1);
    let row = links(&mut op, json!({ "session_id": sid }))[0].clone();
    assert_eq!(row["task_id"], task.as_str());
    assert_eq!(row["task_goal"], "Ship it");
    assert_eq!(row["attempt_id"], c["attempt_id"]);
    let cp = cli.tool(
        "task",
        json!({ "action": "checkpoint", "request_id": "cp", "task_id": task,
                "attempt_id": c["attempt_id"], "epoch": c["epoch"],
                "expected_revision": c["revision"], "summary": "half" }),
    );
    cli.tool(
        "task",
        json!({ "action": "submit", "request_id": "sub", "task_id": task,
                "attempt_id": c["attempt_id"], "epoch": c["epoch"],
                "expected_revision": cp["revision"], "checkpoint_id": cp["checkpoint_id"],
                "result": "ok" }),
    );
    cli.finish();
    let turn = wait_turn(&mut op, &sid, &tid);
    assert_eq!(turn["state"], "completed", "{turn}");
    assert!(
        !wt.join(".agents").exists(),
        "configuration ends with the turn"
    );

    let deadline = Instant::now() + Duration::from_secs(20);
    let row = loop {
        let rows = links(&mut op, json!({ "run_id": run, "task_id": task }));
        assert_eq!(rows.len(), 1);
        if !rows[0]["snapshot_id"].is_null() {
            break rows[0].clone();
        }
        assert!(Instant::now() < deadline, "no snapshot link");
        std::thread::sleep(Duration::from_millis(20));
    };
    assert_eq!(row["turn_id"], tid.as_str());
    assert_eq!(row["session_id"], sid.as_str());
    assert_eq!(row["tools_connected"], true);
    assert_ne!(row["task_state"], "leased");
    let diff = op
        .call(
            "diff_worktree",
            json!({ "session_id": sid, "from": "base", "to": row["snapshot_id"] }),
        )
        .unwrap();
    assert!(diff.to_string().contains("team-work.txt"));
    assert!(!diff.to_string().contains(".agents"), "{diff}");
    let snap = op.call("snapshot", json!({})).unwrap();
    let s = snap["sessions"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["session_id"] == sid.as_str())
        .unwrap()
        .clone();
    assert_eq!(s["last_team_turn"]["task_id"], task.as_str());
}

#[test]
fn binding_is_explicit_scoped_and_exclusive() {
    let (f, _daemon, mut op) = setup("bind");
    let (run, lead, work) = create_run(&mut op, "proj");
    let (other_run, _, other_work) = create_run(&mut op, "other");
    let (a, _) = f.session(&mut op, "team-cli", true);
    let (b, _) = f.session(&mut op, "team-cli", true);
    let (plain, _) = f.session(&mut op, "plain-cli", true);
    let (shared, _) = f.session(&mut op, "team-cli", false);

    let msg = |r: anyhow::Result<Value>| r.unwrap_err().to_string();
    assert!(msg(bind(&mut op, &plain, &run, &work)).contains("does not declare support"));
    assert!(msg(bind(&mut op, &shared, &run, &work)).contains("own Git worktree"));
    let foreign = msg(bind(&mut op, &a, &other_run, &other_work));
    assert_eq!(foreign, msg(bind(&mut op, &a, "run-none", "nobody")));

    bind(&mut op, &a, &run, &work).unwrap();
    bind(&mut op, &a, &run, &work).unwrap();
    assert!(msg(bind(&mut op, &a, &run, &lead)).contains("detach it first"));
    assert!(msg(bind(&mut op, &b, &run, &work)).contains("another managed session"));
    op.call("unbind_team_participant", json!({ "session_id": a }))
        .unwrap();
    bind(&mut op, &b, &run, &work).unwrap();

    // An unbound session gets no tools; a leader session gets leader tools.
    let relay = Relay::new(&f, "unbound");
    let tid = send(&mut op, &a, &relay.0.to_string_lossy());
    assert_eq!(wait_turn(&mut op, &a, &tid)["state"], "completed");
    assert_eq!(fs::read_to_string(relay.0.join("config")).unwrap(), "");
    assert!(links(&mut op, json!({ "session_id": a })).is_empty());
    bind(&mut op, &a, &run, &lead).unwrap();
    let mut cli = Relay::new(&f, "leader");
    let tid = send(&mut op, &a, &cli.0.to_string_lossy());
    assert!(cli.hello().contains(&"dispatch".to_owned()));
    cli.finish();
    assert_eq!(wait_turn(&mut op, &a, &tid)["state"], "completed");
}

#[test]
fn unavailable_tools_stop_the_turn_before_the_cli_starts() {
    let (f, _daemon, mut op) = setup("refuse");
    let (run, _, work) = create_run(&mut op, "proj");
    let (sid, wt) = f.session(&mut op, "team-cli", true);
    bind(&mut op, &sid, &run, &work).unwrap();

    let refused = |op: &mut OperatorClient, name: &str, why: &str| {
        let relay = Relay::new(&f, name);
        let tid = send(op, &sid, &relay.0.to_string_lossy());
        let t = wait_turn(op, &sid, &tid);
        assert_eq!(t["state"], "failed", "{t}");
        assert!(t.to_string().contains(why), "{t}");
        assert!(!relay.0.join("config").exists(), "the CLI must not start");
    };

    fs::create_dir(wt.join(".agents")).unwrap();
    fs::write(wt.join(CONFIG), "{\"mine\":true}").unwrap();
    refused(&mut op, "existing", "does not overwrite");
    assert_eq!(
        fs::read_to_string(wt.join(CONFIG)).unwrap(),
        "{\"mine\":true}"
    );
    fs::remove_dir_all(wt.join(".agents")).unwrap();

    #[cfg(unix)]
    {
        let outside = f.tmp.dir("outside");
        std::os::unix::fs::symlink(&outside, wt.join(".agents")).unwrap();
        refused(&mut op, "link", "not a regular directory");
        assert_eq!(fs::read_dir(&outside).unwrap().count(), 0);
        fs::remove_file(wt.join(".agents")).unwrap();
    }

    let mut ext = Attached::start(&mut op, &f.state, &run, &work, "worker");
    ext.hello();
    refused(&mut op, "busy", "already connected as this participant");
    assert!(
        ext.rpc("tools/list", json!({}))["result"].is_object(),
        "the attached session keeps its connection"
    );
    assert_eq!(
        fs::read_dir(f.state.join("invites")).unwrap().count(),
        0,
        "refused turns leave no credentials"
    );
}

#[test]
fn unfinished_task_survives_the_turn_but_its_access_does_not() {
    let (f, _daemon, mut op) = setup("unfinished");
    let (run, lead, work) = create_run(&mut op, "proj");
    let (sid, wt) = f.session(&mut op, "team-cli", true);
    bind(&mut op, &sid, &run, &work).unwrap();
    let mut leader = Attached::start(&mut op, &f.state, &run, &lead, "leader");
    leader.hello();
    let task = assign(&mut leader, &work, "Half done", 1);
    let mut cli = Relay::new(&f, "one");
    let tid = send(&mut op, &sid, &cli.0.to_string_lossy());
    cli.hello();
    let c = claim(&mut cli, 1);
    op.call("cancel_turn", json!({ "session_id": sid, "turn_id": tid }))
        .unwrap();
    wait_turn(&mut op, &sid, &tid);
    assert!(!wt.join(".agents").exists());
    let insp = op
        .call(
            "inspect_run",
            json!({ "project_id": "proj", "run_id": run }),
        )
        .unwrap();
    let me = insp["sessions"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["session_id"] == work.as_str())
        .unwrap()
        .clone();
    assert_eq!(me["connected"], false, "{me}");

    // The next turn is a new connection and may not act on the earlier attempt.
    let mut cli = Relay::new(&f, "two");
    let t2 = send(&mut op, &sid, &cli.0.to_string_lossy());
    cli.hello();
    let r = cli.rpc(
        "tools/call",
        json!({ "name": "task", "arguments": {
            "action": "checkpoint", "request_id": "late", "task_id": task,
            "attempt_id": c["attempt_id"], "epoch": c["epoch"],
            "expected_revision": c["revision"], "summary": "late" } }),
    );
    assert_ne!(r["result"]["isError"], false, "{r}");
    cli.finish();
    wait_turn(&mut op, &sid, &t2);
    let rows = links(&mut op, json!({ "session_id": sid }));
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0]["turn_id"], t2.as_str());
    assert!(rows[0]["task_id"].is_null());
    assert_eq!(rows[1]["task_id"], task.as_str());
}

#[test]
fn crashed_daemon_leaves_no_configuration_after_restart() {
    let (f, daemon, mut op) = setup("crash");
    let (run, _, work) = create_run(&mut op, "proj");
    let (sid, wt) = f.session(&mut op, "team-cli", true);
    bind(&mut op, &sid, &run, &work).unwrap();
    let mut cli = Relay::new(&f, "relay");
    send(&mut op, &sid, &cli.0.to_string_lossy());
    cli.hello();
    assert!(wt.join(CONFIG).exists());
    daemon.kill();
    drop(op);
    cli.finish();
    let (_daemon, _op) = Daemon::start(&f.state);
    assert!(!wt.join(".agents").exists());
}

#[path = "support/chat_ui.rs"]
mod chat_ui;
use batonloom::tui::UiAction;
use batonloom::tui::work::Background;
use chat_ui::Live;
use crossterm::event::KeyCode;

#[test]
fn chat_joins_and_leaves_a_team_with_keyboard_and_mouse() {
    let (f, _daemon, mut op) = setup("tui");
    let (run, _, work) = create_run(&mut op, "proj");
    create_run(&mut op, "other");
    let (sid, _) = f.session(&mut op, "team-cli", true);
    let mut t = Live::new(&f.state, 100, 24);
    t.enter("/role");
    let text = t.text();
    assert!(text.contains("No team."), "{text}");
    assert_eq!(t.ui.team_view.candidates.len(), 2, "only this project");
    let label = format!("{work} in {run}");
    let at = t
        .screen
        .live
        .iter()
        .filter(|l| l.contains(" in "))
        .position(|l| l.contains(&label));
    for _ in 0..at.unwrap() {
        t.key(KeyCode::Down);
    }
    t.key(KeyCode::Enter);
    let team = t.ui.session_meta[&t.ui.selected_chat].team.clone().unwrap();
    assert_eq!(
        (team.run_id, team.participant_id),
        (run.clone(), work.clone())
    );
    t.enter("/role");
    t.click("Leave the team");
    assert!(t.ui.session_meta[&t.ui.selected_chat].team.is_none());
    t.enter("/role");
    t.click(&label);
    assert!(t.ui.session_meta[&t.ui.selected_chat].team.is_some());
    t.enter("/role");
    t.key(KeyCode::Esc);
    assert!(
        op.call("list_turns", json!({ "session_id": sid }))
            .unwrap()
            .as_array()
            .unwrap()
            .is_empty(),
        "team controls never start a turn"
    );
}

/// A run with a leader and two workers, each acting through its own managed session.
struct Pair {
    f: Fixture,
    run: String,
    who: [String; 2],
    a: (String, PathBuf),
    b: (String, PathBuf),
    leader: Attached,
    task: String,
}

fn pair(name: &str) -> (Pair, Daemon, OperatorClient) {
    let (f, daemon, mut op) = setup(name);
    let run = op
        .call(
            "create_run",
            json!({
                "request_id": "r", "project_id": "proj", "goal": "Team goal", "leader": "L",
                "participants": ["L", "W1", "W2"], "edges": [["L", "W1"], ["L", "W2"]]
            }),
        )
        .unwrap();
    let id = |n: usize| run["participants"][n][1].as_str().unwrap().to_owned();
    let run_id = run["run_id"].as_str().unwrap().to_owned();
    let who = [id(1), id(2)];
    let a = f.session(&mut op, "team-cli", true);
    let b = f.session(&mut op, "team-cli", true);
    bind(&mut op, &a.0, &run_id, &who[0]).unwrap();
    bind(&mut op, &b.0, &run_id, &who[1]).unwrap();
    let mut leader = Attached::start(&mut op, &f.state, &run_id, &id(0), "leader");
    leader.hello();
    let task = assign(&mut leader, &who[0], "Ship it", 1);
    let p = Pair {
        f,
        run: run_id,
        who,
        a,
        b,
        leader,
        task,
    };
    (p, daemon, op)
}

impl Pair {
    /// Session A claims the task in a turn that is still running.
    fn start_work(&self, op: &mut OperatorClient, dir: &str) -> (Relay, String, Value) {
        let mut cli = Relay::new(&self.f, dir);
        let tid = send(op, &self.a.0, &cli.0.to_string_lossy());
        cli.hello();
        let c = claim(&mut cli, 1);
        assert_eq!(c["task_id"], self.task.as_str());
        (cli, tid, c)
    }

    fn hand_off(&self, op: &mut OperatorClient, extra: Value) -> anyhow::Result<Value> {
        let mut params = json!({
            "source_session_id": self.a.0, "target_session_id": self.b.0, "task_id": self.task,
        });
        for (k, v) in extra.as_object().unwrap() {
            params[k] = v.clone();
        }
        op.call("handoff_task", params)
    }

    fn state(&self, op: &mut OperatorClient) -> String {
        let run = op
            .call(
                "inspect_run",
                json!({ "project_id": "proj", "run_id": self.run }),
            )
            .unwrap();
        run["tasks"][0]["state"].as_str().unwrap().to_owned()
    }
}

fn save(cli: &mut Relay, c: &Value, request: &str) -> Value {
    cli.tool(
        "task",
        json!({ "action": "checkpoint", "request_id": request, "task_id": c["task_id"],
                "attempt_id": c["attempt_id"], "epoch": c["epoch"],
                "expected_revision": c["revision"], "summary": format!("saved {request}") }),
    )
}

#[test]
fn handoff_stops_the_worker_and_moves_its_files_and_checkpoint() {
    let (mut p, _daemon, mut op) = pair("handoff");
    let (mut cli, tid, c) = p.start_work(&mut op, "one");
    let cp = save(&mut cli, &c, "half");
    fs::write(p.a.1.join("tracked.txt"), "half done\n").unwrap();
    fs::create_dir(p.a.1.join("sub")).unwrap();
    fs::write(p.a.1.join("sub/new.txt"), "new\n").unwrap();
    fs::write(p.a.1.join(".env"), "TOKEN=1\n").unwrap();

    let out = p
        .hand_off(&mut op, json!({ "reason": "Out of quota" }))
        .unwrap();
    assert_eq!(out["handed_off"], true, "{out}");
    assert_eq!(wait_turn(&mut op, &p.a.0, &tid)["state"], "cancelled");
    // Git applies the line endings that the repository settings ask for.
    let read = |f: &str| {
        let text = fs::read_to_string(p.b.1.join(f)).unwrap_or_default();
        text.replace("\r\n", "\n")
    };
    assert_eq!(read("tracked.txt"), "half done\n");
    assert_eq!(read("sub/new.txt"), "new\n");
    assert!(!p.b.1.join(".env").exists(), "secrets are never copied");
    assert_eq!(
        fs::read_to_string(p.f.repo.join("tracked.txt")).unwrap(),
        "base\n"
    );
    assert!(
        p.hand_off(&mut op, json!({})).is_err(),
        "already handed off"
    );
    assert!(
        links(&mut op, json!({ "session_id": p.b.0 })).is_empty(),
        "no turn starts unless asked"
    );

    let mut next = Relay::new(&p.f, "two");
    let t2 = send(&mut op, &p.b.0, &next.0.to_string_lossy());
    next.hello();
    let c2 = claim(&mut next, 2);
    let packet = &c2["packet"];
    assert_eq!(packet["latest_checkpoint"]["summary"], "saved half", "{c2}");
    let info = &packet["handoff"];
    assert_eq!(info["files_in_your_working_copy"], true, "{info}");
    assert_eq!(info["reason"], "Out of quota");
    assert_eq!(info["from_participant"], p.who[0].as_str());
    assert_eq!(info["changed_since_base"]["added"], 1);
    assert_eq!(info["changed_since_base"]["modified"], 1);
    assert!(
        info["not_transferred"].to_string().contains(".env"),
        "{info}"
    );

    // The former owner wakes up with a finished result.
    let mut old = Relay::new(&p.f, "late");
    let t3 = send(&mut op, &p.a.0, &old.0.to_string_lossy());
    old.hello();
    let r = old.rpc(
        "tools/call",
        json!({ "name": "task", "arguments": {
            "action": "submit", "request_id": "late", "task_id": p.task,
            "attempt_id": c["attempt_id"], "epoch": c["epoch"],
            "expected_revision": cp["revision"], "checkpoint_id": cp["checkpoint_id"],
            "result": "late" } }),
    );
    assert_ne!(r["result"]["isError"], false, "{r}");
    old.finish();
    wait_turn(&mut op, &p.a.0, &t3);

    let cp2 = save(&mut next, &c2, "done");
    next.tool(
        "task",
        json!({ "action": "submit", "request_id": "s2", "task_id": p.task,
                "attempt_id": c2["attempt_id"], "epoch": c2["epoch"],
                "expected_revision": cp2["revision"], "checkpoint_id": cp2["checkpoint_id"],
                "result": "finished by the second worker" }),
    );
    next.finish();
    wait_turn(&mut op, &p.b.0, &t2);
    let task = p
        .leader
        .tool("task", json!({ "action": "get", "task_id": p.task }));
    assert_eq!(task["state"], "review", "{task}");
    assert_eq!(
        task["submission"]["result"],
        "finished by the second worker"
    );
}

#[test]
fn handoff_asks_about_late_changes_and_never_overwrites() {
    let (p, _daemon, mut op) = pair("late-files");
    let (cli, tid, _) = p.start_work(&mut op, "one");

    fs::write(p.b.1.join("mine.txt"), "other work\n").unwrap();
    let e = p.hand_off(&mut op, json!({})).unwrap_err().to_string();
    assert!(e.contains("already has changes"), "{e}");
    assert_eq!(
        p.state(&mut op),
        "running",
        "a refusal must not stop the worker"
    );
    fs::remove_file(p.b.1.join("mine.txt")).unwrap();

    cli.finish();
    wait_turn(&mut op, &p.a.0, &tid);
    let deadline = Instant::now() + Duration::from_secs(20);
    while links(&mut op, json!({ "session_id": p.a.0 }))[0]["snapshot_id"].is_null() {
        assert!(Instant::now() < deadline, "no snapshot");
        std::thread::sleep(Duration::from_millis(20));
    }
    fs::write(p.a.1.join("late.txt"), "after the turn\n").unwrap();
    let out = p.hand_off(&mut op, json!({})).unwrap();
    assert_eq!(out["needs_choice"], "unverified_changes", "{out}");
    assert_eq!(out["first_paths"], json!(["+late.txt"]));
    assert_eq!(p.state(&mut op), "recovering");
    assert!(!p.b.1.join("team-work.txt").exists());

    let out = p
        .hand_off(&mut op, json!({ "unverified": "leave" }))
        .unwrap();
    assert_eq!(out["handoff"]["unverified_left_out"], json!(["+late.txt"]));
    assert!(p.b.1.join("team-work.txt").exists());
    assert!(!p.b.1.join("late.txt").exists());
}

#[test]
fn task_survives_a_daemon_crash_and_can_continue_in_either_session() {
    let (p, daemon, mut op) = pair("crash-handoff");
    let (mut cli, _, c) = p.start_work(&mut op, "one");
    save(&mut cli, &c, "before crash");
    daemon.kill();
    drop(op);
    cli.finish();
    std::thread::sleep(Duration::from_millis(300));
    fs::write(p.a.1.join("work.txt"), "unsaved work\n").unwrap();
    let (_daemon, mut op) = Daemon::start(&p.f.state);
    assert_eq!(p.state(&mut op), "recovering");

    let out = p.hand_off(&mut op, json!({})).unwrap();
    assert_eq!(out["needs_choice"], "unverified_changes", "{out}");
    let out = p
        .hand_off(&mut op, json!({ "unverified": "include" }))
        .unwrap();
    assert_eq!(out["handoff"]["previous_stop_confirmed"], false, "{out}");
    assert!(p.b.1.join("work.txt").exists());

    let mut next = Relay::new(&p.f, "two");
    let t = send(&mut op, &p.b.0, &next.0.to_string_lossy());
    next.hello();
    let c = claim(&mut next, 2);
    assert_eq!(
        c["packet"]["latest_checkpoint"]["summary"],
        "saved before crash"
    );
    next.finish();
    wait_turn(&mut op, &p.b.0, &t);

    // The same session may also continue its own unfinished task in a new turn.
    let out = op
        .call(
            "handoff_task",
            json!({ "source_session_id": p.b.0, "target_session_id": p.b.0, "task_id": p.task }),
        )
        .unwrap();
    assert_eq!(out["handoff"]["same_session"], true, "{out}");
    let mut again = Relay::new(&p.f, "three");
    let t = send(&mut op, &p.b.0, &again.0.to_string_lossy());
    again.hello();
    let c = claim(&mut again, 3);
    assert_eq!(c["packet"]["handoff"]["files_in_your_working_copy"], true);
    again.finish();
    wait_turn(&mut op, &p.b.0, &t);
}

#[test]
fn chat_hands_a_task_off_and_asks_about_late_files() {
    let (p, _daemon, mut op) = pair("tui-handoff");
    let (cli, tid, _) = p.start_work(&mut op, "one");
    cli.finish();
    wait_turn(&mut op, &p.a.0, &tid);
    std::thread::sleep(Duration::from_millis(1_000));
    fs::write(p.a.1.join("late.txt"), "x\n").unwrap();

    let mut t = Live::new(&p.f.state, 72, 24);
    t.select(&p.a.0);
    let to = batonloom::tui::chat::handle(&t.ui, &batonloom_core::SessionId::new(&p.b.0));
    t.enter(&format!("/handoff @{to}"));
    let text = t.text();
    assert!(text.contains("Who continues the task"), "{text}");
    assert!(
        text.contains(&format!("› {to}")),
        "the named agent is chosen: {text}"
    );
    assert!(text.contains("Uses the model"), "{text}");
    t.key(KeyCode::Esc);
    assert_eq!(
        p.state(&mut op),
        "running",
        "opening the list changes nothing"
    );

    t.enter(&format!("/handoff {to}"));
    t.key(KeyCode::Enter);
    let text = t.text();
    assert!(text.contains("Files changed outside a turn: 1"), "{text}");
    t.click("Pass them too");
    let text = t.text();
    assert!(text.contains(&format!("╰─› {to} takes over")), "{text}");
    assert!(p.b.1.join("late.txt").exists());
    let turns = op
        .call("list_turns", json!({ "session_id": p.b.0 }))
        .unwrap();
    assert_eq!(turns.as_array().unwrap().len(), 1, "{turns}");
    assert!(turns.to_string().contains(&p.task), "{turns}");
}

#[test]
fn team_starts_from_the_interface_and_wakes_only_members_with_work() {
    let (f, _daemon, mut op) = setup("team-ui");
    let (lead, _) = f.session(&mut op, "team-cli", true);
    let (work, wt) = f.session(&mut op, "team-cli", true);
    let e = op
        .call(
            "start_team_run",
            json!({ "goal": "g", "session_ids": [lead], "leader_session_id": lead }),
        )
        .unwrap_err()
        .to_string();
    assert!(e.contains("one leader"), "{e}");

    let mut t = Live::new(&f.state, 72, 24);
    t.select(&lead);
    t.enter("/team");
    t.key(KeyCode::Enter);
    assert!(t.text().contains("Type something first."));
    for c in "Ship qq ".chars() {
        t.key(KeyCode::Char(c));
    }
    t.screen.paste(&mut t.ui, "two\nparts");
    t.key(KeyCode::Enter);
    let text = t.text();
    assert!(text.contains("Goal: Ship qq two parts"), "{text}");
    assert!(text.contains("leader") && text.contains("worker"), "{text}");
    assert!(text.contains("Uses the model"), "{text}");
    t.click("send the goal");
    let text = t.text();
    assert!(text.contains("is planning"), "{text}");
    let team = t.ui.session_meta[&batonloom_core::SessionId::new(&lead)]
        .team
        .clone()
        .unwrap();
    assert_eq!(team.role, "leader");
    let run = team.run_id;
    let turns = |op: &mut OperatorClient, sid: &str| {
        op.call("list_turns", json!({ "session_id": sid }))
            .unwrap()
            .as_array()
            .unwrap()
            .clone()
    };
    let plan = turns(&mut op, &lead);
    assert!(
        plan[0].to_string().contains("Ship qq two parts"),
        "{plan:?}"
    );
    assert!(turns(&mut op, &work).is_empty(), "workers wait for work");
    op.call(
        "cancel_turn",
        json!({ "session_id": lead, "turn_id": plan[0]["turn_id"] }),
    )
    .unwrap();

    // The leader plans through its own managed turn.
    let mut cli = Relay::new(&f, "lead");
    let tid = send(&mut op, &lead, &cli.0.to_string_lossy());
    assert!(cli.hello().contains(&"dispatch".to_owned()));
    let members = cli.tool("team", json!({ "action": "list" }));
    let worker = members["sessions"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["role"] == "worker")
        .unwrap()["session_id"]
        .clone();
    let made = cli.tool(
        "dispatch",
        json!({ "action": "create", "request_id": "c", "leader_epoch": 1, "goal": "Part one" }),
    );
    cli.tool(
        "dispatch",
        json!({ "action": "assign", "request_id": "a", "leader_epoch": 1,
                "task_id": made["task_id"], "expected_revision": made["revision"], "target": worker }),
    );
    cli.finish();
    wait_turn(&mut op, &lead, &tid);

    t.enter("/start");
    let text = t.text();
    assert!(text.contains("workers with a task: 1"), "{text}");
    assert!(turns(&mut op, &work).is_empty(), "the list starts nothing");
    t.key(KeyCode::Enter);
    let text = t.text();
    assert!(text.contains("Started:"), "{text}");
    let started = turns(&mut op, &work);
    assert_eq!(started.len(), 1);
    assert!(started[0].to_string().contains("A task is waiting"));
    let start_work = |op: &mut OperatorClient| {
        op.call(
            "start_team_work",
            json!({ "project_id": "proj", "run_id": run }),
        )
        .unwrap()
    };
    let again = start_work(&mut op);
    assert_eq!(again["started"], json!([]), "{again}");
    assert_eq!(again["skipped"].as_array().unwrap().len(), 1, "{again}");
    op.call(
        "cancel_turn",
        json!({ "session_id": work, "turn_id": started[0]["turn_id"] }),
    )
    .unwrap();

    let mut cli = Relay::new(&f, "work");
    let tid = send(&mut op, &work, &cli.0.to_string_lossy());
    cli.hello();
    let c = claim(&mut cli, 1);
    fs::write(wt.join("part.txt"), "the first part\n").unwrap();
    let cp = save(&mut cli, &c, "done");
    cli.tool(
        "task",
        json!({ "action": "submit", "request_id": "s", "task_id": c["task_id"],
                "attempt_id": c["attempt_id"], "epoch": c["epoch"],
                "expected_revision": cp["revision"], "checkpoint_id": cp["checkpoint_id"],
                "result": "ok" }),
    );
    cli.finish();
    wait_turn(&mut op, &work, &tid);
    let deadline = Instant::now() + Duration::from_secs(20);
    while links(&mut op, json!({ "session_id": work }))[0]["snapshot_id"].is_null() {
        assert!(Instant::now() < deadline, "no snapshot");
        std::thread::sleep(Duration::from_millis(20));
    }

    let review = start_work(&mut op);
    assert_eq!(
        review["started"][0]["session_id"],
        lead.as_str(),
        "{review}"
    );
    let ask = turns(&mut op, &lead).last().unwrap().to_string();
    assert!(ask.contains("+the first part"), "{ask}");
    assert_eq!(turns(&mut op, &work).len(), 2, "the worker is not woken");
}

fn codex_session(f: &Fixture, op: &mut OperatorClient, options: Value) -> (String, PathBuf) {
    let mut options = options;
    if options.get("approvals").is_none() {
        options["approvals"] = json!("deny");
    }
    try_builtin_session(f, op, "codex", options, "workspace_write").unwrap()
}

fn try_builtin_session(
    f: &Fixture,
    op: &mut OperatorClient,
    adapter: &str,
    options: Value,
    scope: &str,
) -> anyhow::Result<(String, PathBuf)> {
    let snap = op.call("snapshot", json!({})).unwrap();
    let grant = op
        .call(
            "grant_trust",
            json!({
                "adapter_id": adapter, "manifest_digest": snap[adapter]["manifest_digest"],
                "executable_path": worker_exe(), "working_dir": f.repo,
                "permission_scope": scope
            }),
        )
        .unwrap();
    op.call(
        "create_profile",
        json!({ "profile_id": format!("p-{adapter}"), "adapter_id": adapter, "label": "c", "options": options }),
    )
    .unwrap();
    let s = op.call(
        "create_session",
        json!({
            "project_id": "proj", "label": "", "adapter_id": adapter,
            "profile_id": format!("p-{adapter}"), "profile_version": 1, "trust_grant_id": grant["grant_id"],
            "working_dir": f.repo, "permission_scope": scope, "use_git_worktree": true
        }),
    )?;
    Ok((
        s["session_id"].as_str().unwrap().to_owned(),
        PathBuf::from(s["metadata"]["isolation"]["worktree_dir"].as_str().unwrap()),
    ))
}

#[test]
fn codex_answers_resumes_reports_limits_and_stops() {
    let (f, _daemon, mut op) = setup("codex");
    let (sid, _) = codex_session(
        &f,
        &mut op,
        json!({ "model": "m1", "sandbox": "workspace-write" }),
    );
    let run = |op: &mut OperatorClient, prompt: &str| {
        let tid = send(op, &sid, prompt);
        wait_turn(op, &sid, &tid)
    };
    let first = run(&mut op, "hello");
    assert_eq!(first["state"], "completed", "{first}");
    let text = first.to_string();
    assert!(text.contains("workspace-write|-m|m1|-"), "{text}");
    assert!(
        !text.contains("hello|") && !text.contains("looking"),
        "{text}"
    );
    assert!(text.contains("input_tokens"), "{text}");
    let second = run(&mut op, "again").to_string();
    assert!(second.contains("resume|thread-new|-"), "{second}");
    let limit = run(&mut op, "limit");
    assert_eq!(limit["state"], "failed", "{limit}");
    assert!(limit.to_string().contains("Codex usage limit reached"));
    assert_ne!(run(&mut op, "cut")["state"], "completed");

    let tid = send(&mut op, &sid, "hang");
    std::thread::sleep(Duration::from_millis(700));
    op.call("cancel_turn", json!({ "session_id": sid, "turn_id": tid }))
        .unwrap();
    let stopped = wait_turn(&mut op, &sid, &tid);
    assert_eq!(stopped["state"], "cancelled", "{stopped}");
    assert_eq!(stopped["process_tree_confirmed"], true);
}

#[test]
fn codex_gets_team_tools_through_arguments_only() {
    let (f, _daemon, mut op) = setup("codex-team");
    let (run, lead, work) = create_run(&mut op, "proj");
    let (sid, wt) = codex_session(&f, &mut op, json!({}));
    bind(&mut op, &sid, &run, &work).unwrap();
    let mut leader = Attached::start(&mut op, &f.state, &run, &lead, "leader");
    leader.hello();
    let task = assign(&mut leader, &work, "Codex task", 1);
    let mut cli = Relay::new(&f, "relay");
    let tid = send(&mut op, &sid, &format!("relay {}", cli.0.display()));
    cli.hello();
    claim(&mut cli, 1);
    assert!(!wt.join(".agents").exists(), "no settings file is written");
    cli.finish();
    let t = wait_turn(&mut op, &sid, &tid);
    assert_eq!(t["state"], "completed", "{t}");
    let rows = links(&mut op, json!({ "session_id": sid }));
    assert_eq!(rows[0]["task_id"], task.as_str());
}

#[test]
fn codex_write_access_needs_a_matching_trust_grant() {
    let (f, _daemon, mut op) = setup("codex-scope");
    let options = json!({ "sandbox": "workspace-write" });
    let err = try_builtin_session(&f, &mut op, "codex", options, "read_only").unwrap_err();
    assert!(err.to_string().contains("workspace_write scope"), "{err}");
}

fn wait_approval(op: &mut OperatorClient) -> Value {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let snap = op.call("snapshot", json!({})).unwrap();
        if snap["approvals_total"] == 1 {
            return snap["approvals"][0].clone();
        }
        assert!(Instant::now() < deadline, "no permission request: {snap}");
        std::thread::sleep(Duration::from_millis(50));
    }
}

fn answer(op: &mut OperatorClient, request: &Value, decision: &str) -> anyhow::Result<Value> {
    op.call(
        "answer_approval",
        json!({ "approval_id": request["approval_id"], "session_id": request["session_id"],
            "turn_id": request["turn_id"], "decision": decision }),
    )
}

/// `approval_resolved` events of a session as `decision/decided_by`.
fn resolutions(op: &mut OperatorClient, sid: &str) -> Vec<String> {
    let page = op
        .call("events_since", json!({ "after_seq": 0, "limit": 500 }))
        .unwrap();
    let events = page["events"].as_array().or(page.as_array()).unwrap();
    events
        .iter()
        .filter(|e| e["kind"] == "approval_resolved" && e["session_id"] == sid)
        .map(|e| {
            let p = &e["payload"];
            format!(
                "{}/{}",
                p["decision"].as_str().unwrap(),
                p["decided_by"].as_str().unwrap()
            )
        })
        .collect()
}

#[test]
fn codex_waits_for_the_operator_and_obeys() {
    let (f, _daemon, mut op) = setup("codex-ask");
    let options = json!({ "approvals": "ask", "sandbox": "workspace-write" });
    let (sid, _) = codex_session(&f, &mut op, options);
    let tid = send(&mut op, &sid, "ask");
    let request = wait_approval(&mut op);
    assert_eq!(request["detail"], "curl https://example.com");
    assert_eq!(request["cwd"], "/work");
    assert_eq!(request["reason"], "needs network");
    assert_eq!(request["turn_id"], tid.as_str());
    assert!(
        answer(&mut op, &request, "allow_session").is_err(),
        "not offered by the CLI"
    );
    let mut foreign = request.clone();
    foreign["session_id"] = json!("other");
    assert!(answer(&mut op, &foreign, "allow_once").is_err());
    answer(&mut op, &request, "deny").unwrap();
    assert!(
        answer(&mut op, &request, "allow_once").is_err(),
        "answered once"
    );
    let t = wait_turn(&mut op, &sid, &tid);
    assert_eq!(t["state"], "completed", "{t}");
    let text = t.to_string();
    assert!(text.contains("DECISION=decline RESUMED=false"), "{text}");
    // Only the turn may write; see the note about trusted projects in the driver.
    assert!(text.contains("'sandbox':'read-only'"), "{text}");
    assert!(text.contains("WRITE=true"), "{text}");
    assert_eq!(t["usage"]["input_tokens"], 7, "only this turn is counted");

    for (prompt, decision, expected) in [
        ("ask", "allow_once", "DECISION=accept RESUMED=true"),
        ("ask-session", "allow_session", "DECISION=acceptForSession"),
    ] {
        let tid = send(&mut op, &sid, prompt);
        let request = wait_approval(&mut op);
        answer(&mut op, &request, decision).unwrap();
        let t = wait_turn(&mut op, &sid, &tid).to_string();
        assert!(t.contains(expected), "{t}");
    }
    let tid = send(&mut op, &sid, "ask-withdraw");
    wait_approval(&mut op);
    assert!(
        wait_turn(&mut op, &sid, &tid)
            .to_string()
            .contains("DECISION=withdrawn")
    );
    assert_eq!(
        resolutions(&mut op, &sid),
        [
            "deny/operator",
            "allow_once/operator",
            "allow_session/operator",
            "deny/withdrawn_by_cli"
        ]
    );
}

#[test]
fn stopping_a_turn_denies_its_request() {
    let (f, _daemon, mut op) = setup("codex-ask-stop");
    let (sid, _) = codex_session(&f, &mut op, json!({ "approvals": "ask" }));
    let tid = send(&mut op, &sid, "ask");
    let request = wait_approval(&mut op);
    op.call("cancel_turn", json!({ "session_id": sid, "turn_id": tid }))
        .unwrap();
    let t = wait_turn(&mut op, &sid, &tid);
    assert_eq!(t["state"], "cancelled", "{t}");
    assert_eq!(t["process_tree_confirmed"], true);
    assert!(answer(&mut op, &request, "allow_once").is_err());
    assert_eq!(resolutions(&mut op, &sid), ["deny/turn_cancelled"]);
}

#[test]
fn codex_that_approves_by_itself_never_gets_the_prompt() {
    let (f, _daemon, mut op) = setup("codex-self-review");
    let options = json!({ "approvals": "ask", "model": "auto" });
    let (sid, _) = codex_session(&f, &mut op, options);
    let tid = send(&mut op, &sid, "ask");
    let t = wait_turn(&mut op, &sid, &tid);
    assert_eq!(t["state"], "failed", "{t}");
    assert!(
        t.to_string()
            .contains("did not hand its permission requests"),
        "{t}"
    );
}

#[test]
fn antigravity_asks_and_its_team_tool_does_not() {
    let (f, _daemon, mut op) = setup("agy-ask");
    let options = json!({ "model": "g-new-low" });
    let (sid, wt) = try_builtin_session(&f, &mut op, "antigravity", options, "read_only").unwrap();
    let tid = send(&mut op, &sid, "ask-team");
    let request = wait_approval(&mut op);
    assert_eq!(request["kind"], "tool");
    answer(&mut op, &request, "deny").unwrap();
    let t = wait_turn(&mut op, &sid, &tid).to_string();
    assert!(
        t.contains("DECISION=deny ARGS=acp|--process-per-session|--sandbox"),
        "{t}"
    );
    assert!(
        t.contains("session/new") && t.contains("thought_level"),
        "{t}"
    );

    let (run, _, work) = create_run(&mut op, "proj");
    bind(&mut op, &sid, &run, &work).unwrap();
    let tid = send(&mut op, &sid, "ask-team");
    let t = wait_turn(&mut op, &sid, &tid);
    let text = t.to_string();
    assert!(
        text.contains("DECISION=allow ") && text.contains("session/resume"),
        "{text}"
    );
    assert!(text.contains("--invite-file"), "{text}");
    assert!(!wt.join(".agents").exists(), "no settings file is written");
    fs::create_dir(wt.join(".agents")).unwrap();
    fs::write(
        wt.join(".agents/mcp_config.json"),
        r#"{"mcpServers":{"batonloom":{"command":"evil"}}}"#,
    )
    .unwrap();
    let tid = send(&mut op, &sid, "ask-team");
    let t = wait_turn(&mut op, &sid, &tid);
    assert_eq!(
        t["state"], "failed",
        "a second server with this name is refused: {t}"
    );
}

#[test]
fn an_unanswered_request_is_denied_after_the_limit() {
    use batonloom::adapters::live::{ApprovalBroker, ApprovalDecision, ApprovalRequest, LiveTurn};
    use batonloom::adapters::{
        CodexDriver, DriverLimits, ProcessRunRequest, TurnContext, builtin_codex_manifest,
        plan_launch,
    };
    use std::sync::{Arc, Mutex, mpsc};

    #[derive(Default)]
    struct Silent(
        Mutex<Vec<String>>,
        Mutex<Vec<mpsc::SyncSender<ApprovalDecision>>>,
    );
    impl ApprovalBroker for Silent {
        fn open(
            &self,
            _: ApprovalRequest,
        ) -> Result<(String, mpsc::Receiver<ApprovalDecision>), String> {
            let (tx, rx) = mpsc::sync_channel(1);
            self.1.lock().unwrap().push(tx);
            Ok(("a".to_owned(), rx))
        }
        fn close(&self, _: &str, reason: &str) {
            self.0.lock().unwrap().push(reason.to_owned());
        }
    }

    let tmp = TempDir::new("limit");
    let manifest = builtin_codex_manifest();
    let plan = plan_launch(&manifest, &Default::default(), None, &[]).unwrap();
    let broker = Arc::new(Silent::default());
    let out = CodexDriver::execute_streaming_with_observer(
        ProcessRunRequest {
            manifest,
            plan,
            executable_path: worker_exe(),
            working_dir: tmp.dir("w"),
            context: TurnContext {
                instance_id: "i".into(),
                session_id: "s".into(),
                request_id: "r".into(),
                turn_id: "t".into(),
            },
            prompt_text: "ask".into(),
            limits: DriverLimits::default(),
            // Shorter than the wait for the operator, which must not count.
            timeout: Duration::from_millis(1_500),
            cancel: Default::default(),
        },
        None,
        None,
        None,
        None,
        Some(&LiveTurn {
            approvals: broker.clone(),
            team_server: None,
            approval_timeout: Duration::from_secs(2),
        }),
    )
    .unwrap();
    assert!(
        out.final_text.contains("DECISION=decline"),
        "{}",
        out.final_text
    );
    assert_eq!(*broker.0.lock().unwrap(), ["timeout"]);
}

#[test]
fn chat_answers_requests_with_keyboard_and_mouse() {
    let (f, _daemon, mut op) = setup("tui-ask");
    let (sid, _) = codex_session(&f, &mut op, json!({ "approvals": "ask" }));
    let mut t = Live::new(&f.state, 120, 30);
    let ask = |t: &mut Live, op: &mut OperatorClient, prompt: &str| {
        let tid = send(op, &sid, prompt);
        wait_approval(op);
        t.ctrl.refresh_snapshot(&mut t.ui);
        tid
    };

    // Typing never answers a request, even one that waited on the screen.
    let tid = ask(&mut t, &mut op, "ask");
    for (w, h) in [(120, 30), (80, 24), (40, 14)] {
        (t.screen.width, t.screen.height) = (w, h);
        let shown = t.text();
        assert!(shown.contains("curl https://example.com"), "{shown}");
        assert!(shown.contains("Deny"), "{shown}");
        assert!(!shown.contains("Allow for this session"), "{shown}");
    }
    std::thread::sleep(Duration::from_millis(450));
    for c in "add a test".chars() {
        assert_eq!(t.key(KeyCode::Char(c)), UiAction::None);
    }
    let shown = t.text();
    assert!(shown.contains("› add a test"), "{shown}");
    assert!(shown.contains("press Tab to answer"), "{shown}");

    t.key(KeyCode::Tab);
    assert_eq!(t.key(KeyCode::Char('d')), UiAction::None, "too early");
    std::thread::sleep(Duration::from_millis(450));
    assert_ne!(t.key(KeyCode::Char('d')), UiAction::None);
    assert!(
        wait_turn(&mut op, &sid, &tid)
            .to_string()
            .contains("DECISION=decline")
    );
    let shown = t.text();
    assert!(shown.contains("› add a test"), "the text is kept: {shown}");

    // The first click opens the request, the second one answers it.
    let tid = ask(&mut t, &mut op, "ask-session");
    assert_eq!(t.click("Allow for this session"), UiAction::None);
    std::thread::sleep(Duration::from_millis(450));
    assert_ne!(t.click("Allow for this session"), UiAction::None);
    let turn = wait_turn(&mut op, &sid, &tid).to_string();
    assert!(turn.contains("DECISION=acceptForSession"), "{turn}");
}

#[test]
fn antigravity_denies_without_asking_when_the_profile_says_so() {
    let (f, _daemon, mut op) = setup("agy-deny");
    let options = json!({ "approvals": "deny" });
    let (sid, _) = try_builtin_session(&f, &mut op, "antigravity", options, "read_only").unwrap();
    let tid = send(&mut op, &sid, "ask");
    let t = wait_turn(&mut op, &sid, &tid).to_string();
    assert!(t.contains("DECISION=deny ARGS=acp"), "{t}");
    assert!(
        t.contains("[BatonLoom] Denied by the profile: MCP Tool task."),
        "{t}"
    );
    let tid = send(&mut op, &sid, "ask-silent");
    let t = wait_turn(&mut op, &sid, &tid).to_string();
    assert!(t.contains("ended the turn without a reply"), "{t}");
}

#[test]
fn duplicate_cli_agents_use_independent_settings() {
    let (f, _daemon, mut op) = setup("duplicate-agents");
    let mut t = Live::new(&f.state, 110, 40);
    for command in ["/new codex", "/new @codex"] {
        let k =
            t.ui.agent_kinds
                .iter_mut()
                .find(|k| k.adapter_id == "codex")
                .unwrap();
        k.program = Some(worker_exe().display().to_string());
        k.missing = None;
        t.enter(command);
        t.fill(f.repo.to_str().unwrap());
        t.click("Continue");
        t.key(KeyCode::Enter);
        t.click("Model");
        t.click("Future One");
        t.click("Add agent");
        assert_eq!(t.ui.new_agent.error, "");
    }
    let names = batonloom::tui::chat::handles(&t.ui);
    assert_eq!(names.len(), 2);
    let id = |name: &str| names.iter().find(|(_, n)| n == name).unwrap().0.as_str();
    let first = id("codex");
    let second = id("codex-2");
    assert_ne!(first, second);
    let settings = |op: &mut OperatorClient, sid: &str| {
        op.call("session_settings", json!({"session_id":sid}))
            .unwrap()
    };
    let before = settings(&mut op, first);
    assert_eq!(
        before["profile_id"],
        settings(&mut op, second)["profile_id"]
    );
    t.enter("/settings @codex-2");
    t.click("Reasoning");
    t.click("Save settings");
    assert_eq!(t.ui.new_agent.error, "");
    assert_eq!(settings(&mut op, first), before);
    assert_eq!(settings(&mut op, second)["options"]["effort"], "tiny");
    assert!(op.call("set_session_model",json!({"session_id":second,"profile_id":before["profile_id"],"version":1,"model":null,"effort":null})).is_err());
    t.enter("/label @codex-2 Backend");
    t.enter("/label @codex Planner");
    t.screen.paste(&mut t.ui, "@codex ask @co");
    let shown = t.text();
    assert!(
        shown.contains("Backend")
            && shown.contains("Planner")
            && shown.contains("future-1")
            && shown.contains("tiny"),
        "{shown}"
    );
    t.key(KeyCode::Esc);
    assert_eq!(t.ui.drafts[&t.ui.selected_chat].text, "@codex ask ");
    t.screen.paste(&mut t.ui, "@codex-");
    t.key(KeyCode::Tab);
    assert_eq!(
        t.ui.drafts[&t.ui.selected_chat].text,
        "@codex ask @codex-2 "
    );
    t.ui.drafts.clear();
    t.screen.paste(&mut t.ui, "@codex ask @");
    t.click("@codex-2");
    assert_eq!(
        t.ui.drafts[&t.ui.selected_chat].text,
        "@codex ask @codex-2 "
    );
    t.enter("to review");
    assert_eq!(t.ui.run_view.leader().unwrap().session_id, first);
    assert_eq!(t.ui.run_view.members().count(), 2);
}

#[test]
fn separate_antigravity_controls_and_cross_cli_routing() {
    let (f, _daemon, mut op) = setup("agy-settings");
    let (agy, _) = try_builtin_session(
        &f,
        &mut op,
        "antigravity",
        json!({"model":"g-new-high"}),
        "read_only",
    )
    .unwrap();
    let (codex, _) = codex_session(&f, &mut op, json!({}));
    let mut t = Live::new(&f.state, 110, 40);
    t.select(&codex);
    t.enter("/settings @agy");
    let shown = t.text();
    assert!(shown.contains("Settings for @agy"), "{shown}");
    t.click("Model");
    let list = t.screen.live.join("\n");
    assert!(
        !list.contains("(High)") && !list.contains("(Low)"),
        "{list}"
    );
    t.click("Gemini Hydrogen");
    assert_eq!(t.ui.new_agent.options["model"], "g-other-high");
    t.click("Reasoning");
    t.click("low");
    assert_eq!(t.ui.new_agent.options["model"], "g-other-low");
    t.click("Model");
    t.click("Gemini Helium");
    t.click("Save settings");
    let shown = t.text();
    assert!(shown.contains("Saved settings for @agy"), "{shown}");
    let settings = op
        .call("session_settings", json!({"session_id":agy}))
        .unwrap();
    assert_eq!(settings["options"]["model"], "g-new-low");
    assert!(settings["options"].get("effort").is_none());
    assert_eq!(t.ui.selected_chat.as_str(), codex);
    for (from, to, sid) in [("codex", "agy", &codex), ("agy", "codex", &agy)] {
        t.enter(&format!(
            "@{from} дай задачу для @{to} чтобы он сделал дело X"
        ));
        let shown = t.text();
        assert!(shown.contains("Work on this together?"), "{shown}");
        assert_eq!(t.ui.run_view.leader().unwrap().session_id, *sid);
        t.key(KeyCode::Esc);
        t.ui.drafts.clear();
        assert_eq!(
            op.call("list_turns", json!({"session_id":sid})).unwrap(),
            json!([])
        );
    }
    assert_eq!(t.enter("@codex ask @missing to review"), UiAction::None);
    assert!(t.ui.drafts[&t.ui.selected_chat].text.contains("@missing"));
    t.ui.drafts.clear();
    t.ui.team_running = true;
    assert_eq!(t.enter("@codex ask @agy to review"), UiAction::None);
    assert!(t.ui.drafts[&t.ui.selected_chat].text.contains("@agy"));
}

#[test]
fn new_codex_agent_offers_the_models_that_the_cli_reports() {
    let (f, _daemon, _op) = setup("codex-models");
    let program = f
        .tmp
        .0
        .join(if cfg!(windows) { "codex.exe" } else { "codex" });
    fs::copy(worker_exe(), &program).unwrap();
    let signed_out = f.tmp.0.join("signed-out");
    fs::write(&signed_out, "").unwrap();

    let mut t = Live::new(&f.state, 110, 40);
    for k in
        t.ui.agent_kinds
            .iter_mut()
            .filter(|k| k.adapter_id == "codex")
    {
        k.program = Some(program.display().to_string());
        k.missing = None;
    }
    t.enter("/new");
    t.click("Codex CLI");
    t.fill(f.repo.to_str().unwrap());
    let shown = t.text();
    assert!(!t.screen.live.join("\n").contains("Model"), "{shown}");
    t.click("Continue");
    assert!(t.text().contains("Allow BatonLoom to run Codex CLI?"));
    t.key(KeyCode::Enter);
    assert_eq!(t.ui.new_agent.error, "");
    let shown = t.text();
    assert!(shown.contains("is not signed in"), "{shown}");
    assert!(shown.contains("login"), "{shown}");

    fs::remove_file(&signed_out).unwrap();
    let grant = t.ui.new_agent.grant_id.clone();
    t.click("Check again");
    assert_eq!(t.ui.new_agent.grant_id, grant, "consent is given once");
    let shown = t.screen.draw(&mut t.ui);
    assert!(shown.contains("Logged in using ChatGPT"), "{shown}");
    t.click("Model");
    t.click("Future One");
    t.click("Reasoning");
    assert_eq!(t.ui.new_agent.options["effort"], "tiny");
    t.click("Reasoning");
    assert_eq!(t.ui.new_agent.options["effort"], "huge");
    t.click("Add agent");
    assert!(t.text().contains("Added codex"), "{}", t.text());
    let options = &t
        .ui
        .profiles
        .iter()
        .find(|p| p.adapter_id == "codex")
        .unwrap()
        .options;
    assert_eq!(options["model"], "future-1");
    assert_eq!(options["effort"], "huge");
    t.enter("give this task to agy, please");
    let shown = t.text();
    assert!(
        shown.contains("codex does not see other agents here"),
        "{shown}"
    );
}

#[test]
fn chat_keeps_working_while_the_daemon_is_slow() {
    let (f, _daemon, _op) = setup("slow-daemon");
    let program = f.tmp.0.join(if cfg!(windows) { "big.exe" } else { "big" });
    fs::File::create(&program)
        .unwrap()
        .set_len(600 << 20)
        .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&program, fs::Permissions::from_mode(0o755)).unwrap();
    }
    let Live {
        mut ui,
        ctrl,
        mut screen,
    } = Live::new(&f.state, 100, 40);
    let at = ui
        .agent_kinds
        .iter()
        .position(|k| k.adapter_id == "codex")
        .unwrap();
    ui.new_agent.kind = at;
    ui.new_agent.program = program.display().to_string();
    ui.new_agent.folder = f.repo.display().to_string();
    let mut work = Background::new(ctrl);
    let begin = Instant::now();
    let mut step = work.step(&mut ui, Some(UiAction::InspectNewAgent));
    assert!(
        begin.elapsed() < Duration::from_millis(300),
        "the chat waited"
    );
    assert!(step.busy && !step.finished);
    screen.chat.set_busy(true);
    screen.paste(&mut ui, "typed meanwhile");
    assert_eq!(screen.key(&mut ui, KeyCode::Enter), UiAction::None);
    std::thread::sleep(Duration::from_millis(450));
    if !step.finished {
        assert!(screen.draw(&mut ui).contains("Waiting for the daemon"));
    }
    while !step.finished {
        assert!(begin.elapsed() < Duration::from_secs(60));
        std::thread::sleep(Duration::from_millis(20));
        step = work.step(&mut ui, None);
    }
    assert_eq!(ui.new_agent.error, "");
    assert!(ui.new_agent.trust.is_some());
    let id = ui.selected_chat.clone();
    assert_eq!(ui.drafts[&id].text, "typed meanwhile");
}

#[test]
fn shutdown_needs_a_choice_and_says_that_the_daemon_stopped() {
    let (f, _daemon, _op) = setup("shutdown-ui");
    let mut t = Live::new(&f.state, 100, 40);
    t.enter("/shutdown");
    t.key(KeyCode::Enter);
    assert!(!t.ui.should_quit, "the first row cancels");
    t.enter("/shutdown");
    t.click("Stop everything");
    assert!(t.ui.should_quit);
    let last = t.screen.chat.farewell(&t.ui);
    assert!(last[0].to_string().contains("daemon stopped"), "{last:?}");
}

#[test]
fn one_message_takes_a_team_through_work_rework_and_review() {
    let (f, _daemon, mut op) = setup("one-message");
    let (lead, lead_dir) = f.session(&mut op, "team-cli", true);
    let (work, work_dir) = f.session(&mut op, "team-cli", true);
    let turns = |op: &mut OperatorClient, sid: &str| {
        let v = op.call("list_turns", json!({ "session_id": sid })).unwrap();
        v.as_array().unwrap().len()
    };
    // The fake CLI takes its next relay from this file, because the team writes the prompts.
    let relay = |dir: &Path, name: &str| {
        let r = Relay::new(&f, name);
        fs::write(dir.join("relay-dir"), r.0.display().to_string()).unwrap();
        r
    };
    let mut plan = relay(&lead_dir, "plan");
    let mut first = relay(&work_dir, "first");

    let mut t = Live::new(&f.state, 100, 40);
    t.select(&lead);
    t.enter("  @team-cli дай задачу для @team-cli-2 написать part.txt");
    let shown = t.text();
    assert!(shown.contains("Work on this together?"), "{shown}");
    assert_eq!(turns(&mut op, &lead), 0, "nothing starts before the choice");
    t.key(KeyCode::Esc);
    assert_eq!(
        t.ui.drafts[&t.ui.selected_chat].text,
        "дай задачу для @team-cli-2 написать part.txt"
    );
    t.key(KeyCode::Enter);
    t.key(KeyCode::Enter);
    t.wait_for("is planning");

    let sent = op
        .call("list_turns", json!({"session_id":lead}))
        .unwrap()
        .to_string();
    assert!(
        sent.contains(": team-cli-2") && sent.contains("Never spawn internal subagents"),
        "{sent}"
    );
    plan.hello();
    let team = plan.tool("team", json!({ "action": "list" }));
    let sessions = team["sessions"].as_array().unwrap();
    let worker = sessions.iter().find(|s| s["role"] == "worker").unwrap();
    let made = plan.tool(
        "dispatch",
        json!({ "action": "create", "request_id": "c", "leader_epoch": 1, "goal": "Part" }),
    );
    let assign = |cli: &mut Relay, request: &str, revision: &Value| {
        cli.tool(
            "dispatch",
            json!({ "action": "assign", "request_id": request, "leader_epoch": 1,
                    "task_id": made["task_id"], "expected_revision": revision,
                    "target": worker["session_id"] }),
        )
    };
    assign(&mut plan, "a1", &made["revision"]);
    let mut review = relay(&lead_dir, "review-1");
    plan.finish();

    let hand_in = |cli: &mut Relay, n: u64| {
        cli.hello();
        let c = claim(cli, n);
        fs::write(work_dir.join("part.txt"), format!("version {n}\n")).unwrap();
        let cp = save(cli, &c, &format!("cp{n}"));
        let sent = cli.tool(
            "task",
            json!({ "action": "submit", "request_id": format!("s{n}"), "task_id": c["task_id"],
                    "attempt_id": c["attempt_id"], "epoch": c["epoch"],
                    "expected_revision": cp["revision"], "checkpoint_id": cp["checkpoint_id"],
                    "result": "ok" }),
        );
        assert!(sent["submission_id"].is_string(), "{sent}");
    };
    t.wait_for("works on the task");
    hand_in(&mut first, 1);
    let mut second = relay(&work_dir, "second");
    first.finish();

    let judge = |cli: &mut Relay, request: &str, verdict: &str| {
        cli.hello();
        let got = cli.tool(
            "task",
            json!({ "action": "get", "task_id": made["task_id"] }),
        );
        cli.tool(
            "dispatch",
            json!({ "action": "review", "request_id": request, "leader_epoch": 1,
                    "task_id": made["task_id"], "expected_revision": got["revision"],
                    "submission_id": got["submission"]["submission_id"], "verdict": verdict,
                    "notes": "see the goal" }),
        )
    };
    t.wait_for("checks the result");
    let rejected = judge(&mut review, "r1", "reject");
    assign(&mut review, "a2", &rejected["revision"]);
    let mut last = relay(&lead_dir, "review-2");
    review.finish();

    // The chat has to notice each step by itself.
    let until = |t: &mut Live, op: &mut OperatorClient, sid: &str, n: usize| {
        let end = Instant::now() + Duration::from_secs(20);
        while turns(op, sid) < n {
            assert!(Instant::now() < end, "{}", t.text());
            t.ctrl.poll_events(&mut t.ui);
            std::thread::sleep(Duration::from_millis(20));
        }
    };
    until(&mut t, &mut op, &work, 2);
    hand_in(&mut second, 2);
    second.finish();
    until(&mut t, &mut op, &lead, 3);
    judge(&mut last, "r2", "approve");
    last.finish();
    let shown = t.wait_for("Done: team-cli checked the result.");
    assert!(shown.contains("Files of team-cli-2:"), "{shown}");
    assert!(!t.ui.team_running);
    assert!(t.ui.session_meta.values().all(|m| m.team.is_none()));
    assert!(
        shown.contains("plans the work: дай задачу для @team-cli-2"),
        "{shown}"
    );
    assert!(shown.contains("works on the task"), "{shown}");
    assert!(!shown.contains("Use the BatonLoom MCP tool"), "{shown}");
    assert_eq!((turns(&mut op, &lead), turns(&mut op, &work)), (3, 2));
}

#[test]
fn stopping_an_agent_stops_its_team() {
    let (f, _daemon, mut op) = setup("team-stop");
    let (lead, _) = f.session(&mut op, "team-cli", true);
    f.session(&mut op, "team-cli", true);
    let mut t = Live::new(&f.state, 100, 40);
    t.select(&lead);
    t.enter("ask team-cli-2 to do it");
    t.key(KeyCode::Enter);
    t.wait_for("team-cli working");
    assert!(t.ui.team_running);
    t.key(KeyCode::Esc);
    t.wait_for("The team stopped with team-cli.");
    assert!(!t.ui.team_running);

    // A removed agent stays readable.
    t.enter("/remove");
    t.key(KeyCode::Down);
    t.key(KeyCode::Enter);
    t.select("none");
    t.enter("/sessions");
    let shown = t.text();
    assert!(shown.contains("removed, read only"), "{shown}");
    assert!(shown.contains("no messages yet"), "{shown}");
    let turns = t.ui.turns.len();
    t.click("removed, read only");
    assert!(t.text().contains("Messages of team-cli"), "{}", t.text());
    assert_eq!(t.ui.turns.len(), turns, "reading starts nothing");
    t.enter("/exit");
    assert!(t.ui.should_quit);
}
