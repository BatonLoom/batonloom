//! Team demo without any model. `demo-agent` is a scripted stand-in for an AI CLI: BatonLoom
//! starts it as a managed process, and it uses the same team tools as a real one.

use crate::ipc::operator::OperatorClient;
use anyhow::{Context, Result, anyhow, bail};
use serde_json::{Value, json};
use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::time::{Duration, Instant};

pub const ADAPTER_ID: &str = "demo-agent";
const PROJECT: &str = "demo";
const GOAL: &str = "Build a small greeting page";
const FILES: [(&str, &str); 3] = [
    (
        "index.html",
        "<!doctype html>\n<link rel=\"stylesheet\" href=\"style.css\">\n<h1 id=\"hello\"></h1>\n<script src=\"hello.js\"></script>\n",
    ),
    ("style.css", "h1 { font-family: sans-serif; }\n"),
    (
        "hello.js",
        "document.getElementById(\"hello\").textContent = \"Hello from two agents\";\n",
    ),
];
const STALL: Duration = Duration::from_secs(15 * 60);
const STEP_TIMEOUT: Duration = Duration::from_secs(60);

// ---- The scripted agent -------------------------------------------------------------------

struct Tools {
    child: Child,
    to: ChildStdin,
    from: BufReader<ChildStdout>,
    id: u64,
    /// Keeps request IDs unique. Windows soon gives the process ID to another agent.
    nonce: u128,
}

impl Tools {
    /// Starts the MCP server that BatonLoom configured for this session.
    fn connect() -> Result<Self> {
        let text = fs::read_to_string(".agents/mcp_config.json")
            .context("this session is not in a team")?;
        let config: Value = serde_json::from_str(&text)?;
        let server = &config["mcpServers"]["batonloom"];
        let args = server["args"].as_array().context("no MCP arguments")?;
        let mut child = Command::new(server["command"].as_str().context("no MCP command")?)
            .args(args.iter().filter_map(Value::as_str))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()?;
        let to = child.stdin.take().context("no stdin")?;
        let from = BufReader::new(child.stdout.take().context("no stdout")?);
        let mut tools = Self {
            child,
            to,
            from,
            id: 0,
            nonce: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_nanos(),
        };
        tools.rpc(
            "initialize",
            json!({ "protocolVersion": "2025-11-25", "capabilities": {},
                    "clientInfo": { "name": "batonloom-demo-agent", "version": "1" } }),
        )?;
        let ready = json!({ "jsonrpc": "2.0", "method": "notifications/initialized" });
        writeln!(tools.to, "{ready}")?;
        Ok(tools)
    }

    fn rpc(&mut self, method: &str, params: Value) -> Result<Value> {
        self.id += 1;
        let line = json!({ "jsonrpc": "2.0", "id": self.id, "method": method, "params": params });
        writeln!(self.to, "{line}")?;
        let mut reply = String::new();
        self.from.read_line(&mut reply)?;
        serde_json::from_str(&reply).context("the MCP server closed")
    }

    fn call(&mut self, tool: &str, mut args: Value) -> Result<Value> {
        if !matches!(args["action"].as_str(), Some("wait" | "get" | "list")) {
            args["request_id"] = json!(format!("demo-{}-{}", self.nonce, self.id));
        }
        let reply = self.rpc("tools/call", json!({ "name": tool, "arguments": args }))?;
        if reply["result"]["isError"] != false {
            let text = reply["result"]["content"][0]["text"]
                .as_str()
                .or(reply["error"]["message"].as_str())
                .unwrap_or("the tool call failed");
            bail!("{text}");
        }
        Ok(reply["result"]["structuredContent"].clone())
    }
}

impl Drop for Tools {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn say(kind: &str, text: &str) {
    println!(
        "{}",
        json!({ "type": kind, "data": { "text": text, "id": "demo" } })
    );
    let _ = std::io::stdout().flush();
}

pub fn run_agent() -> Result<()> {
    let mut prompt = String::new();
    std::io::stdin().read_to_string(&mut prompt)?;
    let reply = if prompt.starts_with("You lead a team in BatonLoom") {
        plan(&prompt)
    } else if prompt.starts_with("Tasks of your BatonLoom team are waiting") {
        review(&prompt)
    } else if prompt.starts_with("A task is waiting") || prompt.starts_with("Continue task") {
        work()
    } else if prompt.trim().eq_ignore_ascii_case("late") {
        submit_late()
    } else {
        Ok(
            "I am a scripted demo agent, not an AI model. I only react to team tasks. \
            Type /start to go on with the team."
                .to_owned(),
        )
    };
    match reply {
        Ok(text) => say("final", &text),
        Err(e) => say("failed", &format!("{e:#}")),
    }
    Ok(())
}

fn after<'a>(text: &'a str, mark: &str) -> Option<&'a str> {
    let rest = &text[text.find(mark)? + mark.len()..];
    Some(
        rest.split(|c: char| c.is_whitespace() || c == ',' || c == ')')
            .next()
            .unwrap_or(""),
    )
}

fn leader_epoch(prompt: &str) -> Result<u64> {
    after(prompt, "`leader_epoch` ")
        .and_then(|n| n.parse().ok())
        .context("no leader epoch in the message")
}

fn plan(prompt: &str) -> Result<String> {
    let epoch = leader_epoch(prompt)?;
    let list = prompt
        .split_once("as `target`):\n")
        .context("no workers in the message")?
        .1;
    let (target, name) = list
        .lines()
        .next()
        .and_then(|l| l.strip_prefix("- "))
        .and_then(|l| l.split_once(": "))
        .context("no worker in the message")?;
    let names = FILES.map(|(n, _)| n).join(", ");
    let mut tools = Tools::connect()?;
    let task = tools.call(
        "dispatch",
        json!({ "action": "create", "leader_epoch": epoch, "goal": GOAL,
                "acceptance": [format!("The project contains {names}")] }),
    )?;
    tools.call(
        "dispatch",
        json!({ "action": "assign", "leader_epoch": epoch, "task_id": task["task_id"],
                "expected_revision": task["revision"], "target": target }),
    )?;
    Ok(format!(
        "I created one task and gave it to {name}: {GOAL}.\n\n\
         Next: type /start and press Enter to start {name}."
    ))
}

/// Keeps the old attempt outside the working copy, so a late result can be shown.
fn attempt_file(worktree: &Path) -> Result<PathBuf> {
    let link = fs::read_to_string(worktree.join(".git"))?;
    let dir = link.trim().strip_prefix("gitdir: ").context("no gitdir")?;
    Ok(Path::new(dir).join("batonloom-demo.json"))
}

fn work() -> Result<String> {
    let mut tools = Tools::connect()?;
    let offer = tools.call(
        "task",
        json!({ "action": "wait", "after_seq": 0, "timeout_ms": 3000 }),
    )?;
    if offer["task_id"].is_null() {
        bail!("no task is waiting for me");
    }
    let claim = tools.call(
        "task",
        json!({ "action": "claim", "event_id": offer["event_id"],
                "delivery_seq": offer["delivery_seq"], "task_id": offer["task_id"],
                "offer_id": offer["offer_id"], "expected_revision": offer["revision"] }),
    )?;
    let handed_off = !claim["packet"]["handoff"].is_null();
    let mut written = Vec::new();
    for (i, (name, text)) in FILES.iter().enumerate() {
        if Path::new(name).exists() {
            say("delta", &format!("{name} is already here.\n"));
            continue;
        }
        fs::write(name, text)?;
        written.push(*name);
        say("delta", &format!("Wrote {name}.\n"));
        if i == 0 && !handed_off {
            let saved = checkpoint(
                &mut tools,
                &claim,
                "index.html is ready, two files are left",
            )?;
            let mut old = claim.clone();
            old["revision"] = saved["revision"].clone();
            old["checkpoint_id"] = saved["checkpoint_id"].clone();
            fs::write(attempt_file(Path::new("."))?, old.to_string())?;
            say(
                "delta",
                "\nI pretend to be stuck here with two files left.\n\
                 Next: type @builder and press Enter, then /handoff, and choose finisher.\n",
            );
            std::thread::sleep(STALL);
            bail!("nobody took the task over");
        }
        std::thread::sleep(Duration::from_millis(400));
    }
    let saved = checkpoint(&mut tools, &claim, "all three files are ready")?;
    tools.call(
        "task",
        json!({ "action": "submit", "task_id": claim["task_id"],
                "attempt_id": claim["attempt_id"], "epoch": claim["epoch"],
                "expected_revision": saved["revision"], "checkpoint_id": saved["checkpoint_id"],
                "result": format!("Added {}", written.join(", ")) }),
    )?;
    Ok(format!(
        "I continued from the saved checkpoint, added {}, and submitted the task.\n\n\
         Next: type /start again, so the leader reviews the diff.",
        written.join(" and ")
    ))
}

fn checkpoint(tools: &mut Tools, claim: &Value, summary: &str) -> Result<Value> {
    tools.call(
        "task",
        json!({ "action": "checkpoint", "task_id": claim["task_id"],
                "attempt_id": claim["attempt_id"], "epoch": claim["epoch"],
                "expected_revision": claim["revision"], "summary": summary }),
    )
}

fn submit_late() -> Result<String> {
    let old: Value = serde_json::from_str(
        &fs::read_to_string(attempt_file(Path::new("."))?).context("I have no earlier attempt")?,
    )?;
    let sent = Tools::connect()?.call(
        "task",
        json!({ "action": "submit", "task_id": old["task_id"], "attempt_id": old["attempt_id"],
                "epoch": old["epoch"], "expected_revision": old["revision"],
                "checkpoint_id": old["checkpoint_id"], "result": "late result" }),
    );
    match sent {
        Ok(_) => bail!("BatonLoom accepted my late result"),
        Err(e) => Ok(format!(
            "I tried to submit my old result. BatonLoom rejected it: {e}"
        )),
    }
}

fn review(prompt: &str) -> Result<String> {
    let epoch = leader_epoch(prompt)?;
    let mut tools = Tools::connect()?;
    let mut out = String::new();
    for part in prompt.split("\n## Task ").skip(1) {
        let id = part.split_whitespace().next().unwrap_or("");
        let task = tools.call("task", json!({ "action": "get", "task_id": id }))?;
        let missing: Vec<_> = FILES
            .iter()
            .filter(|(n, _)| !part.contains(&format!("+++ b/{n}")))
            .map(|(n, _)| *n)
            .collect();
        let mut verdict = json!({
            "action": "review", "leader_epoch": epoch, "task_id": id,
            "expected_revision": task["revision"],
            "submission_id": task["submission"]["submission_id"], "verdict": "approve",
        });
        if missing.is_empty() {
            out.push_str("The diff contains all three files. I approved the task.\n");
        } else {
            verdict["verdict"] = json!("reject");
            verdict["notes"] = json!(format!("Missing: {}", missing.join(", ")));
            out.push_str("Some files are missing. I rejected the task.\n");
        }
        tools.call("dispatch", verdict)?;
    }
    out.push_str("\nThat is the whole demo. Send \"late\" to Builder to see an outdated result being rejected.");
    Ok(out)
}

// ---- The demo project ----------------------------------------------------------------------

pub struct TeamDemo {
    root: PathBuf,
    pub state: PathBuf,
    op: OperatorClient,
    run: String,
    /// Planner, Builder, Finisher.
    sessions: [String; 3],
}

impl TeamDemo {
    /// Creates a throwaway repository and three sessions, and asks the leader to plan.
    pub fn start(program: &Path) -> Result<Self> {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_nanos();
        let root = std::env::temp_dir().join(format!("batonloom-demo-{nanos}"));
        let (repo, state) = (root.join("project"), root.join("state"));
        fs::create_dir_all(&repo)?;
        let made = Self::build(program, root.clone(), &repo, state.clone());
        if made.is_err() {
            clean(&root, &state);
        }
        made
    }

    fn build(program: &Path, root: PathBuf, repo: &Path, state: PathBuf) -> Result<Self> {
        fs::write(repo.join("README.md"), "# Demo project\n")?;
        for args in [
            &["init", "-q"][..],
            &["add", "."],
            &["commit", "-qm", "Start"],
        ] {
            git(repo, args)?;
        }
        crate::launch::ensure_daemon(program, &state)?;
        let mut op = OperatorClient::connect(&state)?;
        let manifest = json!({
            "version": 1, "id": ADAPTER_ID, "label": "Scripted agent (no AI)",
            "driver": "process", "program": "batonloom", "args": ["demo-agent"],
            "options": [], "input": "stdin_text", "team_tools": "agents_mcp_config",
            "output": {
                "format": "jsonl", "event": "/type",
                "map": { "delta": "delta", "final": "result", "failed": "error" },
                "text": "/data/text", "session": "/data/id"
            }
        });
        let adapter = op.call(
            "import_adapter",
            json!({ "manifest_json": manifest.to_string(), "source_label": "built-in demo" }),
        )?;
        let grant = op.call(
            "grant_trust",
            json!({ "adapter_id": ADAPTER_ID, "manifest_digest": adapter["manifest_digest"],
                    "executable_path": program, "working_dir": repo,
                    "permission_scope": "read_only" }),
        )?;
        op.call(
            "create_profile",
            json!({ "profile_id": "demo", "adapter_id": ADAPTER_ID,
                    "label": "Scripted agent (no AI)", "options": {} }),
        )?;
        let mut session = |label: &str| -> Result<String> {
            let s = op.call(
                "create_session",
                json!({ "project_id": PROJECT, "label": label, "adapter_id": ADAPTER_ID,
                        "profile_id": "demo", "profile_version": 1,
                        "trust_grant_id": grant["grant_id"], "working_dir": repo,
                        "permission_scope": "read_only", "use_git_worktree": true }),
            )?;
            text(&s, "session_id")
        };
        let sessions = [
            session("Planner")?,
            session("Builder")?,
            session("Finisher")?,
        ];
        let run = op.call(
            "start_team_run",
            json!({ "goal": GOAL, "session_ids": sessions, "leader_session_id": sessions[0],
                    "start": true }),
        )?;
        if let Some(e) = run["start_error"].as_str() {
            bail!("the demo leader did not start: {e}");
        }
        Ok(Self {
            root,
            state,
            op,
            run: text(&run, "run_id")?,
            sessions,
        })
    }

    /// Plays the whole story without a terminal and checks each step.
    pub fn play(&mut self, out: &mut impl Write) -> Result<()> {
        let [lead, first, second] = self.sessions.clone();
        writeln!(out, "Scripted agents, no AI model. Goal: {GOAL}")?;
        self.task_state(&["queued"])?;
        self.idle(&lead)?;
        writeln!(out, "1. Planner created a task and assigned it to Builder.")?;

        self.start_work()?;
        let worktree = self.worktree(&first)?;
        let deadline = Instant::now() + STEP_TIMEOUT;
        let task = loop {
            let run = self.inspect()?;
            let task = &run["tasks"][0];
            // Builder writes this file right after its checkpoint.
            if attempt_file(&worktree).is_ok_and(|f| f.exists()) {
                break text(task, "task_id")?;
            }
            wait(deadline, "Builder did not start the task")?;
        };
        writeln!(
            out,
            "2. Builder wrote {}, saved a checkpoint, and got stuck.",
            FILES[0].0
        )?;

        let moved = self.op.call(
            "handoff_task",
            json!({ "source_session_id": first, "target_session_id": second, "task_id": task,
                    "reason": "Builder is stuck", "start": true }),
        )?;
        if moved["handed_off"] != true {
            bail!("the handoff was not completed: {moved}");
        }
        writeln!(
            out,
            "3. BatonLoom stopped Builder and gave its file and checkpoint to Finisher."
        )?;
        self.task_state(&["review"])?;
        self.idle(&second)?;
        writeln!(
            out,
            "4. Finisher added the other two files and submitted the task."
        )?;

        self.op.call(
            "send_message",
            json!({ "session_id": first, "prompt_text": "late", "client_msg_id": "late" }),
        )?;
        self.said(&first, "BatonLoom rejected it")?;
        writeln!(
            out,
            "5. Builder tried to submit its old result. BatonLoom rejected it."
        )?;

        // The review message contains the diff of this snapshot.
        let snapshot = self.last_snapshot(&second)?;
        self.start_work()?;
        self.task_state(&["done", "completed", "accepted"])?;
        writeln!(out, "6. Planner checked the diff and approved the task.\n")?;
        let diff = self.op.call(
            "diff_worktree",
            json!({ "session_id": second, "from": "base", "to": snapshot,
                    "include_patch": true }),
        )?;
        let patch = diff["diff"]["text"].as_str().unwrap_or("");
        if FILES
            .iter()
            .any(|(n, _)| !patch.contains(&format!("+++ b/{n}")))
        {
            bail!("the final diff is incomplete");
        }
        writeln!(out, "Finisher's changes since the base commit:\n{patch}")?;
        if self.root.join("project").join(FILES[0].0).exists() {
            bail!("the project folder was changed");
        }
        writeln!(
            out,
            "The project folder itself is unchanged.\nBatonLoom team check: OK"
        )?;
        Ok(())
    }

    fn inspect(&mut self) -> Result<Value> {
        self.op.call(
            "inspect_run",
            json!({ "project_id": PROJECT, "run_id": self.run }),
        )
    }

    fn start_work(&mut self) -> Result<()> {
        let deadline = Instant::now() + STEP_TIMEOUT;
        loop {
            let r = self.op.call(
                "start_team_work",
                json!({ "project_id": PROJECT, "run_id": self.run }),
            )?;
            if r["started"].as_array().is_some_and(|s| !s.is_empty()) {
                return Ok(());
            }
            wait(deadline, &format!("no agent started: {r}"))?;
        }
    }

    fn task_state(&mut self, wanted: &[&str]) -> Result<()> {
        let deadline = Instant::now() + STEP_TIMEOUT;
        loop {
            let run = self.inspect()?;
            let state = run["tasks"][0]["state"].as_str().unwrap_or("none");
            if wanted.contains(&state) {
                return Ok(());
            }
            let what = format!("the task is '{state}', expected {wanted:?}");
            if wait(deadline, "").is_err() {
                bail!("{what}{}", self.last_replies());
            }
        }
    }

    /// The last turn of every session, so a failed check says what the agents did.
    fn last_replies(&mut self) -> String {
        let mut out = String::new();
        for (name, id) in ["Planner", "Builder", "Finisher"]
            .iter()
            .zip(self.sessions.clone())
        {
            let turns = self.turns(&id).unwrap_or_default();
            let Some(turn) = turns.last() else { continue };
            let reply = self.op.call(
                "get_turn_text",
                json!({ "session_id": id, "turn_id": turn["turn_id"] }),
            );
            let reply = reply.map_or_else(|e| e.to_string(), |r| r.to_string());
            out.push_str(&format!("\n{name}: {} {reply}", turn["state"]));
        }
        out
    }

    fn turns(&mut self, session: &str) -> Result<Vec<Value>> {
        let turns = self
            .op
            .call("list_turns", json!({ "session_id": session }))?;
        Ok(turns.as_array().cloned().unwrap_or_default())
    }

    fn idle(&mut self, session: &str) -> Result<()> {
        let deadline = Instant::now() + STEP_TIMEOUT;
        loop {
            let turns = self.turns(session)?;
            match turns.last().and_then(|t| t["state"].as_str()) {
                Some("completed") => return Ok(()),
                Some(s @ ("failed" | "cancelled" | "indeterminate")) => {
                    bail!("a demo agent ended as {s}: {turns:?}")
                }
                _ => wait(deadline, "a demo agent did not finish")?,
            }
        }
    }

    fn said(&mut self, session: &str, needle: &str) -> Result<()> {
        let deadline = Instant::now() + STEP_TIMEOUT;
        loop {
            let turns = self.turns(session)?;
            if let Some(turn) = turns.last() {
                let reply = self.op.call(
                    "get_turn_text",
                    json!({ "session_id": session, "turn_id": turn["turn_id"] }),
                )?;
                if reply.to_string().contains(needle) {
                    return Ok(());
                }
            }
            wait(deadline, &format!("an agent did not say '{needle}'"))?;
        }
    }

    fn worktree(&mut self, session: &str) -> Result<PathBuf> {
        let all = self.op.call("list_sessions", json!({}))?;
        let found = all
            .as_array()
            .into_iter()
            .flatten()
            .find(|s| s["session_id"] == session)
            .context("the demo session is missing")?;
        Ok(PathBuf::from(
            found["metadata"]["isolation"]["worktree_dir"]
                .as_str()
                .context("the demo session has no worktree")?,
        ))
    }

    fn last_snapshot(&mut self, session: &str) -> Result<String> {
        let deadline = Instant::now() + STEP_TIMEOUT;
        loop {
            let rows = self
                .op
                .call("list_task_turns", json!({ "session_id": session }))?;
            if let Some(id) = rows[0]["snapshot_id"].as_str() {
                return Ok(id.to_owned());
            }
            wait(deadline, "no snapshot of the finished work")?;
        }
    }
}

impl Drop for TeamDemo {
    fn drop(&mut self) {
        clean(&self.root, &self.state);
    }
}

/// Stops the demo daemon with its agents and removes the throwaway folder.
fn clean(root: &Path, state: &Path) {
    if let Ok(mut op) = OperatorClient::connect(state) {
        let _ = op.call("shutdown", json!({}));
    }
    let deadline = Instant::now() + Duration::from_secs(15);
    while fs::remove_dir_all(root).is_err() && root.exists() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(100));
    }
}

fn wait(deadline: Instant, what: &str) -> Result<()> {
    if Instant::now() >= deadline {
        bail!("{what}");
    }
    std::thread::sleep(Duration::from_millis(50));
    Ok(())
}

fn text(v: &Value, key: &str) -> Result<String> {
    v[key]
        .as_str()
        .map(str::to_owned)
        .ok_or_else(|| anyhow!("no '{key}' in {v}"))
}

fn git(dir: &Path, args: &[&str]) -> Result<()> {
    let out = crate::background_command("git")
        .args(["-c", "user.name=BatonLoom demo"])
        .args(["-c", "user.email=demo@localhost"])
        .args(["-c", "commit.gpgsign=false"])
        .args(args)
        .current_dir(dir)
        .output()
        .context("the team demo needs Git in PATH")?;
    if !out.status.success() {
        bail!("git failed: {}", String::from_utf8_lossy(&out.stderr));
    }
    Ok(())
}
