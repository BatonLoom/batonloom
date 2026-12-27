//! Runs one turn over a two-way JSON-RPC connection so the CLI can wait for the operator's
//! permission: Codex through `codex app-server`, Antigravity through `agy acp`.

use crate::adapters::antigravity::{
    AntigravityNotice, AntigravityTurnMeta, StreamCli, StreamJsonState, apply_env, publish_meta,
    validate_conversation_id,
};
use crate::adapters::error::{AdapterError, sanitize_for_diagnostics, sanitize_terminal_text};
use crate::adapters::manifest::{is_shell_script_extension, parse_strict_json};
use crate::adapters::process::{ChildReapGuard, ProcessRunRequest, TurnEvent, TurnOutput};
use serde::Serialize;
use serde_json::{Map, Value, json};
use std::collections::{BTreeMap, VecDeque};
use std::io::{ErrorKind, Read, Write};
use std::process::Stdio;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, Sender, SyncSender, TryRecvError};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

/// Profile option shared by the built-in CLIs.
pub const APPROVALS_OPTION: &str = "approvals";
pub const CODEX_APPROVALS_CHOICES: &[&str] = &["ask", "deny"];
/// With `cli-rules`, `agy` runs headless and decides by itself what needs permission.
pub const ANTIGRAVITY_APPROVALS_CHOICES: &[&str] = &["ask", "deny", "cli-rules"];
/// An unanswered request is denied after this time.
pub const APPROVAL_TIMEOUT: Duration = Duration::from_secs(10 * 60);

const MAX_DETAIL_BYTES: usize = 16 * 1024;
const MAX_FIELD_BYTES: usize = 2 * 1024;
const MAX_PENDING: usize = 16;
const MAX_ACTIVITY_CHARS: usize = 160;
const MAX_TRACKED_FILE_CHANGES: usize = 64;
const CANCEL_GRACE: Duration = Duration::from_millis(1_000);
const EXIT_GRACE: Duration = Duration::from_millis(2_000);

fn approvals(options: &BTreeMap<String, String>) -> &str {
    options.get(APPROVALS_OPTION).map_or("ask", String::as_str)
}

/// `codex exec` already refuses everything outside its sandbox, so it covers `deny`.
pub fn codex_is_live(options: &BTreeMap<String, String>) -> bool {
    approvals(options) == "ask"
}

/// Headless `agy` writes files without asking, so `deny` has to answer its requests.
pub fn antigravity_is_live(options: &BTreeMap<String, String>) -> bool {
    approvals(options) != "cli-rules"
}

/// One action the CLI will not perform until the operator decides.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ApprovalRequest {
    /// `command`, `file`, `network`, `tool`, or `access`.
    pub kind: &'static str,
    pub title: String,
    /// The exact action. Hidden characters are escaped and a cut is always stated.
    pub detail: String,
    pub cwd: String,
    pub reason: String,
    /// The CLI itself offers to remember the decision until its session ends.
    pub allow_session: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApprovalDecision {
    AllowOnce,
    AllowSession,
    Deny,
}

/// Shows requests to the operator. Every request is bound to one turn.
pub trait ApprovalBroker: Send + Sync {
    /// Returns the request ID and the channel for the decision. An error means "deny".
    fn open(
        &self,
        request: ApprovalRequest,
    ) -> Result<(String, Receiver<ApprovalDecision>), String>;
    /// Withdraws a request that nobody can answer anymore.
    fn close(&self, id: &str, reason: &str);
}

/// Makes invisible and direction-changing characters visible, so that the operator
/// approves what will really run.
fn visible(text: &str, max: usize) -> String {
    let mut out = String::new();
    for (at, c) in text.char_indices() {
        if out.len() >= max {
            out.push_str(&format!("\n[cut: {} more bytes]", text.len() - at));
            break;
        }
        let hidden = (c.is_control() && c != '\n')
            || matches!(c, '\u{ad}' | '\u{61c}' | '\u{200b}'..='\u{200f}' | '\u{2028}'..='\u{202e}'
                | '\u{2060}'..='\u{206f}' | '\u{feff}' | '\u{e0000}'..='\u{e007f}');
        if hidden {
            out.extend(c.escape_unicode());
        } else {
            out.push(c);
        }
    }
    out
}

/// Lists JSON fields one per line with readable strings.
fn describe(value: &Value) -> String {
    let show = |v: &Value| match v {
        Value::String(s) => s.clone(),
        other => other.to_string(),
    };
    match value {
        Value::Object(map) => map
            .iter()
            .map(|(k, v)| format!("{k}: {}", show(v)))
            .collect::<Vec<_>>()
            .join("\n"),
        other => show(other),
    }
}

fn text<'a>(v: &'a Value, key: &str) -> &'a str {
    v.get(key).and_then(Value::as_str).unwrap_or("")
}

fn protocol(msg: impl Into<String>) -> AdapterError {
    AdapterError::protocol_error(Some("output"), msg.into())
}

/// Outgoing half of the connection. A separate thread writes, so a stuck CLI cannot block stop.
struct Peer {
    tx: Sender<Vec<u8>>,
    next_id: u64,
    jsonrpc: bool,
}

impl Peer {
    fn send(&self, mut message: Value) {
        if self.jsonrpc {
            message["jsonrpc"] = json!("2.0");
        }
        let mut line = message.to_string().into_bytes();
        line.push(b'\n');
        // A closed pipe shows up as the end of output, which the main loop reports.
        let _ = self.tx.send(line);
    }

    fn call(&mut self, method: &str, params: Value) -> u64 {
        self.next_id += 1;
        self.send(json!({ "id": self.next_id, "method": method, "params": params }));
        self.next_id
    }

    fn notify(&self, method: &str, params: Value) {
        self.send(json!({ "method": method, "params": params }));
    }

    fn reply(&self, id: &Value, result: Value) {
        self.send(json!({ "id": id, "result": result }));
    }

    fn refuse(&self, id: &Value) {
        self.send(json!({
            "id": id,
            "error": { "code": -32601, "message": "not supported by BatonLoom" }
        }));
    }
}

fn one_line(raw: &str) -> String {
    let flat = sanitize_terminal_text(raw).replace(['\n', '\r', '\t'], " ");
    let mut line: String = flat.trim().chars().take(MAX_ACTIVITY_CHARS).collect();
    if flat.trim().chars().count() > MAX_ACTIVITY_CHARS {
        line.push('…');
    }
    line
}

/// Short lines for a finished Codex item. Unknown items are skipped.
fn codex_activity(item: &Value) -> Vec<String> {
    let failed = matches!(item["status"].as_str(), Some("failed" | "declined"));
    match text(item, "type") {
        "commandExecution" => {
            let command = one_line(text(item, "command"));
            vec![match (failed, item["exitCode"].as_i64()) {
                (_, Some(code)) if code != 0 => format!("Ran {command} (exit {code})"),
                (true, _) => format!("Did not run {command}"),
                _ => format!("Ran {command}"),
            }]
        }
        "fileChange" => item["changes"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|c| {
                let verb = match (failed, c["kind"]["type"].as_str()) {
                    (true, _) => "Did not change",
                    (_, Some("add")) => "Added",
                    (_, Some("delete")) => "Deleted",
                    _ => "Edited",
                };
                format!("{verb} {}", one_line(text(c, "path")))
            })
            .collect(),
        "mcpToolCall" => vec![format!(
            "Used {} {}",
            one_line(text(item, "server")),
            one_line(text(item, "tool"))
        )],
        "webSearch" => vec![format!("Searched {}", one_line(text(item, "query")))],
        _ => Vec::new(),
    }
}

/// What a request from the CLI means for the operator.
enum Ask {
    Operator(ApprovalRequest),
    Reply(Value),
    Unsupported,
}

struct Turn {
    state: StreamJsonState,
    prompt_sent: bool,
    delta: Option<(SyncSender<TurnEvent>, crate::adapters::process::TurnContext)>,
    meta: Option<Arc<Mutex<AntigravityTurnMeta>>>,
    notice: Option<SyncSender<AntigravityNotice>>,
}

impl Turn {
    fn say(&self, text: String) {
        if let Some((tx, context)) = &self.delta {
            let _ = tx.try_send(TurnEvent::Delta {
                text,
                context: context.clone(),
            });
        }
    }

    /// Reports one action of the CLI. It is shown live and is not part of the answer.
    fn did(&self, text: String) {
        if let Some((tx, context)) = &self.delta {
            let _ = tx.try_send(TurnEvent::Activity {
                text,
                context: context.clone(),
            });
        }
    }

    fn publish(&self) {
        publish_meta(&self.state, self.meta.as_ref(), self.notice.as_ref());
    }

    fn session(&mut self, id: &str) -> Result<(), AdapterError> {
        self.state.init_conversation_id = Some(validate_conversation_id(id, "/sessionId")?);
        Ok(())
    }

    /// Adds BatonLoom's own remarks, so that a refused turn is never an empty success.
    fn remark(&mut self, name: &str, denied: &[String]) {
        let mut answer = self.state.final_text.take().unwrap_or_default();
        let mut notes = Vec::new();
        if !denied.is_empty() {
            notes.push(format!(
                "[BatonLoom] Denied by the profile: {}. The work may be incomplete.",
                denied.join("; ")
            ));
        }
        if answer.trim().is_empty() {
            answer.clear();
            notes.push(format!(
                "[BatonLoom] {name} ended the turn without a reply."
            ));
        }
        for note in notes {
            if !answer.is_empty() && !answer.ends_with('\n') {
                answer.push('\n');
            }
            answer.push_str(&note);
        }
        self.state.final_text = Some(answer);
    }

    fn finish(&mut self, status: &str, error: Option<Value>) {
        self.state.saw_result = true;
        self.state.result_status = Some(status.to_owned());
        if error.is_some() {
            self.state.result_error = error;
        }
        self.publish();
    }
}

/// The part of the conversation that differs between CLIs.
trait Protocol {
    fn start(&mut self, peer: &mut Peer);
    fn response(
        &mut self,
        id: u64,
        result: Result<&Value, &Value>,
        peer: &mut Peer,
        turn: &mut Turn,
    ) -> Result<(), AdapterError>;
    /// Returns the RPC ID of an approval request that the CLI no longer waits for.
    fn notification(&mut self, method: &str, params: &Value, turn: &mut Turn) -> Option<Value>;
    fn request(&mut self, method: &str, params: &Value) -> Ask;
    fn decide(&self, method: &str, params: &Value, decision: ApprovalDecision) -> Value;
    fn cancel(&mut self, peer: &mut Peer);
}

struct Pending {
    rpc_id: Value,
    method: String,
    params: Value,
    broker_id: String,
    answer: Receiver<ApprovalDecision>,
    opened: Instant,
}

/// Everything a live turn needs besides the ordinary launch request.
pub struct LiveTurn {
    pub approvals: Arc<dyn ApprovalBroker>,
    /// `command` and `args` of the team tools server for this turn.
    pub team_server: Option<Value>,
    pub approval_timeout: Duration,
}

pub(super) fn require_live(live: Option<&LiveTurn>) -> Result<&LiveTurn, AdapterError> {
    live.ok_or_else(|| {
        AdapterError::unsupported_capability(
            Some("approvals"),
            "nobody can answer permission requests here; set approvals to 'deny'",
        )
    })
}

pub(super) struct Observer {
    pub delta_tx: Option<SyncSender<TurnEvent>>,
    pub meta: Option<Arc<Mutex<AntigravityTurnMeta>>>,
    pub notice: Option<SyncSender<AntigravityNotice>>,
}

pub(super) fn run_codex(
    cli: &StreamCli,
    req: ProcessRunRequest,
    live: &LiveTurn,
    observer: Observer,
    spawns: Option<&AtomicUsize>,
) -> Result<TurnOutput, AdapterError> {
    let mut codex = Codex {
        prompt: req.prompt_text.clone(),
        cwd: req.working_dir.to_string_lossy().into_owned(),
        options: req.plan.selected_options.clone(),
        resume: req.plan.resume_id.clone(),
        ..Codex::default()
    };
    run(cli, req, live, observer, spawns, &mut codex, false)
}

pub(super) fn run_antigravity(
    cli: &StreamCli,
    req: ProcessRunRequest,
    live: &LiveTurn,
    observer: Observer,
    spawns: Option<&AtomicUsize>,
) -> Result<TurnOutput, AdapterError> {
    let mut acp = Acp {
        prompt: req.prompt_text.clone(),
        cwd: req.working_dir.to_string_lossy().into_owned(),
        options: req.plan.selected_options.clone(),
        resume: req.plan.resume_id.clone(),
        team_server: live.team_server.clone(),
        ..Acp::default()
    };
    run(cli, req, live, observer, spawns, &mut acp, true)
}

enum Line {
    Text(Vec<u8>),
    TooLong,
}

fn read_lines(
    mut stdout: impl Read,
    max_line: usize,
    max_total: usize,
    tx: &SyncSender<Line>,
) -> Option<()> {
    let mut buf = [0u8; 8192];
    let (mut line, mut total) = (Vec::new(), 0usize);
    loop {
        let n = match stdout.read(&mut buf) {
            Ok(0) => return Some(()),
            Ok(n) => n,
            Err(e) if e.kind() == ErrorKind::Interrupted => continue,
            Err(_) => return Some(()),
        };
        total += n;
        for &b in &buf[..n] {
            if b == b'\n' {
                tx.send(Line::Text(std::mem::take(&mut line))).ok()?;
            } else {
                line.push(b);
            }
        }
        if line.len() > max_line || total > max_total {
            return tx.send(Line::TooLong).ok();
        }
    }
}

fn run(
    cli: &StreamCli,
    req: ProcessRunRequest,
    live: &LiveTurn,
    observer: Observer,
    spawns: Option<&AtomicUsize>,
    proto: &mut dyn Protocol,
    jsonrpc: bool,
) -> Result<TurnOutput, AdapterError> {
    let name = cli.name;
    if req.manifest.driver != cli.driver || req.plan.driver != cli.driver {
        return Err(AdapterError::unsupported_capability(
            Some("driver"),
            format!("this runner only supports driver '{}'", cli.driver.as_str()),
        ));
    }
    if is_shell_script_extension(&req.executable_path.to_string_lossy()) {
        return Err(AdapterError::unsupported_capability(
            Some("program"),
            "shell wrapper scripts (.bat/.cmd) are forbidden",
        ));
    }
    if !req.executable_path.is_file() {
        return Err(AdapterError::program_not_found(
            "executable file does not exist",
        ));
    }
    let mut cmd = crate::background_command(&req.executable_path);
    cmd.args(&req.plan.args)
        .current_dir(&req.working_dir)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    apply_env(&mut cmd, cli.env_allowed);
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        cmd.process_group(0);
    }
    if req.cancel.load(Ordering::SeqCst) {
        return Err(AdapterError::cancelled(
            "turn cancelled before process launch",
        ));
    }
    if let Some(counter) = spawns {
        counter.fetch_add(1, Ordering::SeqCst);
    }
    let mut child = cmd.spawn().map_err(|e| {
        AdapterError::io_error(format!("failed to spawn {name} executable: {}", e.kind()))
    })?;
    let (stdin, stdout, stderr) = (child.stdin.take(), child.stdout.take(), child.stderr.take());
    let mut guard = ChildReapGuard::new(child);
    let (Some(mut stdin), Some(stdout), Some(mut stderr)) = (stdin, stdout, stderr) else {
        let tree = guard.kill_and_wait();
        return Err(
            AdapterError::io_error("child pipes are unavailable").with_process_tree_confirmed(tree)
        );
    };

    let (out_tx, out_rx) = mpsc::channel::<Vec<u8>>();
    thread::spawn(move || {
        while let Ok(line) = out_rx.recv() {
            if stdin.write_all(&line).and_then(|()| stdin.flush()).is_err() {
                return;
            }
        }
    });
    let (line_tx, line_rx) = mpsc::sync_channel(64);
    let limits = req.limits;
    thread::spawn(move || {
        read_lines(
            stdout,
            limits.max_line_bytes,
            limits.max_stdout_bytes,
            &line_tx,
        )
    });
    let stderr_tail = Arc::new(Mutex::new(Vec::<u8>::new()));
    let tail = Arc::clone(&stderr_tail);
    thread::spawn(move || {
        let mut buf = [0u8; 4096];
        while let Ok(n) = stderr.read(&mut buf) {
            if n == 0 {
                break;
            }
            let mut tail = tail.lock().expect("stderr tail");
            tail.extend_from_slice(&buf[..n]);
            let extra = tail.len().saturating_sub(limits.max_stderr_tail_bytes);
            tail.drain(..extra);
        }
    });

    let mut peer = Peer {
        tx: out_tx,
        next_id: 0,
        jsonrpc,
    };
    let mut turn = Turn {
        state: StreamJsonState::new(),
        prompt_sent: false,
        delta: observer.delta_tx.map(|tx| (tx, req.context.clone())),
        meta: observer.meta,
        notice: observer.notice,
    };
    let mut pending: Vec<Pending> = Vec::new();
    let outcome = converse(
        name,
        &req,
        live,
        proto,
        &mut peer,
        &mut turn,
        &line_rx,
        &mut pending,
    );
    for p in pending.drain(..) {
        live.approvals.close(&p.broker_id, "turn_ended");
    }

    // End of input asks the server to exit; its helpers are stopped with it either way.
    drop(peer);
    let mut exit_code = 0;
    let exit_deadline = Instant::now() + EXIT_GRACE;
    let tree = loop {
        while line_rx.try_recv().is_ok() {}
        match guard.try_wait() {
            Ok(Some(status)) => {
                guard.child = None;
                exit_code = status.code().unwrap_or(-1);
                break guard.confirmed;
            }
            Ok(None) if outcome.is_ok() && Instant::now() < exit_deadline => {
                thread::sleep(Duration::from_millis(5));
            }
            _ => break guard.kill_and_wait(),
        }
    };
    drop(line_rx);
    let raw_tail = stderr_tail.lock().expect("stderr tail").clone();
    let stderr_tail = sanitize_for_diagnostics(&String::from_utf8_lossy(&raw_tail));
    let sent = turn.prompt_sent;
    let state = turn.state;
    let finish = |err: AdapterError, uncertain: bool| {
        let err = err.with_process_tree_confirmed(tree);
        if uncertain {
            err.with_uncertain_outcome()
        } else {
            err
        }
    };
    match outcome {
        Err(Some(err)) => return Err(finish(err, sent)),
        Err(None) => {
            return Err(finish(
                (cli.classify)(None, None, &stderr_tail, exit_code),
                sent,
            ));
        }
        Ok(()) => {}
    }
    if state.result_status.as_deref() != Some("SUCCESS") {
        let err = (cli.classify)(
            state.result_status.as_deref(),
            state.result_error.as_ref(),
            &stderr_tail,
            exit_code,
        );
        return Err(finish(err, false));
    }
    Ok(TurnOutput {
        context: req.context,
        final_text: state.final_text.unwrap_or_default(),
        deltas: Vec::new(),
        native_session_id: state.init_conversation_id,
        confirmed_model: state.confirmed_model,
        usage: state.usage,
        ignored_unknown_events: state.ignored_unknown_events,
        ignored_unknown_fields: state.ignored_unknown_fields,
        stderr_tail,
        exit_code,
        process_tree_confirmed: tree,
    })
}

/// Exchanges messages until the turn has a result. `Err(None)` means the CLI closed its output.
#[allow(clippy::too_many_arguments)]
fn converse(
    name: &str,
    req: &ProcessRunRequest,
    live: &LiveTurn,
    proto: &mut dyn Protocol,
    peer: &mut Peer,
    turn: &mut Turn,
    lines: &Receiver<Line>,
    pending: &mut Vec<Pending>,
) -> Result<(), Option<AdapterError>> {
    let mut deadline = Instant::now() + req.timeout;
    let mut last_tick = Instant::now();
    let mut cancel_deadline: Option<Instant> = None;
    let deny_all = approvals(&req.plan.selected_options) == "deny";
    let mut denied: Vec<String> = Vec::new();
    let cancelled = || Some(AdapterError::cancelled("turn cancelled by operator"));
    proto.start(peer);
    loop {
        let now = Instant::now();
        // The operator's thinking time does not use up the turn.
        if !pending.is_empty() {
            deadline += now - last_tick;
        }
        last_tick = now;

        if req.cancel.load(Ordering::SeqCst) && cancel_deadline.is_none() {
            for p in pending.drain(..) {
                live.approvals.close(&p.broker_id, "turn_cancelled");
                peer.reply(
                    &p.rpc_id,
                    proto.decide(&p.method, &p.params, ApprovalDecision::Deny),
                );
            }
            if !turn.prompt_sent {
                return Err(cancelled());
            }
            proto.cancel(peer);
            cancel_deadline = Some(now + CANCEL_GRACE);
        }
        if cancel_deadline.is_some_and(|d| now >= d) {
            return Err(cancelled());
        }
        if now >= deadline {
            return Err(Some(AdapterError::timeout(format!(
                "{name} turn exceeded configured timeout"
            ))));
        }

        let mut i = 0;
        while i < pending.len() {
            let decision = match pending[i].answer.try_recv() {
                Ok(d) => d,
                Err(TryRecvError::Disconnected) => ApprovalDecision::Deny,
                Err(TryRecvError::Empty)
                    if pending[i].opened.elapsed() >= live.approval_timeout =>
                {
                    live.approvals.close(&pending[i].broker_id, "timeout");
                    // An answer may have been accepted just before the request was closed.
                    pending[i]
                        .answer
                        .try_recv()
                        .unwrap_or(ApprovalDecision::Deny)
                }
                Err(TryRecvError::Empty) => {
                    i += 1;
                    continue;
                }
            };
            let p = pending.remove(i);
            peer.reply(&p.rpc_id, proto.decide(&p.method, &p.params, decision));
        }

        let raw = match lines.recv_timeout(Duration::from_millis(10)) {
            Ok(Line::Text(raw)) => raw,
            Ok(Line::TooLong) => {
                return Err(Some(AdapterError::output_limit(format!(
                    "{name} output exceeded configured limit"
                ))));
            }
            Err(RecvTimeoutError::Timeout) => continue,
            Err(RecvTimeoutError::Disconnected) if cancel_deadline.is_some() => {
                return Err(cancelled());
            }
            Err(RecvTimeoutError::Disconnected) => return Err(None),
        };
        if raw.iter().all(u8::is_ascii_whitespace) {
            continue;
        }
        let message = std::str::from_utf8(&raw)
            .ok()
            .and_then(|s| parse_strict_json(s.trim()).ok())
            .filter(Value::is_object)
            .ok_or_else(|| protocol(format!("malformed {name} JSON message")))?;
        let method = message.get("method").and_then(Value::as_str);
        let empty = Value::Null;
        let params = message.get("params").unwrap_or(&empty);
        match (method, message.get("id")) {
            (Some(method), Some(id)) => {
                let ask = proto.request(method, params);
                match ask {
                    Ask::Unsupported => peer.refuse(id),
                    Ask::Reply(result) => peer.reply(id, result),
                    Ask::Operator(request) if deny_all => {
                        const MAX_LISTED: usize = 8;
                        if !denied.contains(&request.title) && denied.len() < MAX_LISTED {
                            denied.push(request.title);
                        }
                        peer.reply(id, proto.decide(method, params, ApprovalDecision::Deny));
                    }
                    Ask::Operator(request) => {
                        let opened = if cancel_deadline.is_some() || pending.len() >= MAX_PENDING {
                            Err("not accepted".to_owned())
                        } else {
                            live.approvals.open(request)
                        };
                        match opened {
                            Ok((broker_id, answer)) => pending.push(Pending {
                                rpc_id: id.clone(),
                                method: method.to_owned(),
                                params: params.clone(),
                                broker_id,
                                answer,
                                opened: Instant::now(),
                            }),
                            Err(_) => {
                                peer.reply(id, proto.decide(method, params, ApprovalDecision::Deny))
                            }
                        }
                    }
                }
            }
            (Some(method), None) => {
                if let Some(resolved) = proto.notification(method, params, turn)
                    && let Some(at) = pending.iter().position(|p| p.rpc_id == resolved)
                {
                    let p = pending.remove(at);
                    live.approvals.close(&p.broker_id, "withdrawn_by_cli");
                }
            }
            (None, Some(id)) => {
                let id = id
                    .as_u64()
                    .ok_or_else(|| protocol(format!("{name} answered an unknown request")))?;
                let result = match message.get("error") {
                    Some(e) => Err(e),
                    None => Ok(message.get("result").unwrap_or(&empty)),
                };
                proto.response(id, result, peer, turn)?;
            }
            (None, None) => return Err(Some(protocol(format!("unknown {name} message")))),
        }
        if turn.state.saw_result {
            return if cancel_deadline.is_some() {
                Err(cancelled())
            } else {
                turn.remark(name, &denied);
                Ok(())
            };
        }
    }
}

// Codex app-server.

#[derive(Default)]
struct Codex {
    prompt: String,
    cwd: String,
    options: BTreeMap<String, String>,
    resume: Option<String>,
    initialize: u64,
    open_thread: u64,
    start_turn: u64,
    thread_id: String,
    turn_id: String,
    usage_before: Option<Value>,
    /// Codex describes a file change when it starts, not in the approval request.
    file_changes: VecDeque<(String, String)>,
}

impl Codex {
    fn command_request(&self, params: &Value) -> ApprovalRequest {
        let network = params
            .get("networkApprovalContext")
            .filter(|n| n.is_object());
        let mut detail = text(params, "command").to_owned();
        if let Some(n) = network {
            detail = format!("{}://{}\n{detail}", text(n, "protocol"), text(n, "host"));
        }
        for key in ["additionalPermissions", "stdin"] {
            if let Some(extra) = params.get(key).filter(|v| !v.is_null()) {
                detail.push_str(&format!("\n{key}: {extra}"));
            }
        }
        if detail.trim().is_empty() {
            detail = describe(params);
        }
        ApprovalRequest {
            kind: if network.is_some() {
                "network"
            } else {
                "command"
            },
            title: if network.is_some() {
                "Connect to the network".to_owned()
            } else {
                "Run a command".to_owned()
            },
            detail: visible(&detail, MAX_DETAIL_BYTES),
            cwd: self.cwd_of(params),
            reason: visible(text(params, "reason"), MAX_FIELD_BYTES),
            allow_session: params
                .get("availableDecisions")
                .and_then(Value::as_array)
                .is_some_and(|d| d.iter().any(|v| v == "acceptForSession")),
        }
    }

    fn cwd_of(&self, params: &Value) -> String {
        let cwd = text(params, "cwd");
        visible(
            if cwd.is_empty() { &self.cwd } else { cwd },
            MAX_FIELD_BYTES,
        )
    }
}

/// Codex asks before running an MCP tool with an empty form. Any other form needs real input.
fn is_plain_confirmation(params: &Value) -> bool {
    text(params, "mode") != "url"
        && params["requestedSchema"]
            .get("properties")
            .is_none_or(|p| p.as_object().is_some_and(Map::is_empty))
}

impl Protocol for Codex {
    fn start(&mut self, peer: &mut Peer) {
        self.initialize = peer.call(
            "initialize",
            json!({ "clientInfo": {
                "name": "batonloom", "title": "BatonLoom", "version": env!("CARGO_PKG_VERSION")
            }}),
        );
    }

    fn response(
        &mut self,
        id: u64,
        result: Result<&Value, &Value>,
        peer: &mut Peer,
        turn: &mut Turn,
    ) -> Result<(), AdapterError> {
        let result = match result {
            Ok(r) => r,
            // The turn may have ended on its own just before it was interrupted.
            Err(_) if ![self.initialize, self.open_thread, self.start_turn].contains(&id) => {
                return Ok(());
            }
            Err(e) => {
                turn.finish("ERROR", Some(e.clone()));
                return Ok(());
            }
        };
        if id == self.initialize {
            peer.notify("initialized", json!({}));
            let mut params = json!({
                "cwd": self.cwd,
                // A thread opened with write access makes Codex add the project to the trusted
                // ones in the user's settings, so write access is given to the turn instead.
                "sandbox": "read-only",
                "approvalPolicy": "on-request",
                "approvalsReviewer": "user",
            });
            if let Some(model) = self.options.get("model") {
                params["model"] = json!(model);
            }
            self.open_thread = if let Some(thread) = &self.resume {
                params["threadId"] = json!(thread);
                params["excludeTurns"] = json!(true);
                peer.call("thread/resume", params)
            } else {
                peer.call("thread/start", params)
            };
        } else if id == self.open_thread {
            // Codex can approve actions by itself. Without this check the operator would
            // not notice that nobody asks.
            if result["approvalsReviewer"] != "user" || result["approvalPolicy"] != "on-request" {
                return Err(AdapterError::unsupported_capability(
                    Some("approvals"),
                    "Codex did not hand its permission requests to BatonLoom. Update Codex or set approvals to 'deny' in the profile.",
                ));
            }
            self.thread_id = text(&result["thread"], "id").to_owned();
            turn.session(&self.thread_id)?;
            turn.state.confirmed_model = result
                .get("model")
                .and_then(Value::as_str)
                .map(sanitize_for_diagnostics);
            turn.publish();
            let mut params = json!({
                "threadId": self.thread_id,
                "input": [{ "type": "text", "text": self.prompt }],
            });
            if let Some(effort) = self.options.get("effort") {
                params["effort"] = json!(effort);
            }
            if self.options.get("sandbox").map(String::as_str) == Some("workspace-write") {
                params["sandboxPolicy"] = json!({ "type": "workspaceWrite" });
            }
            turn.prompt_sent = true;
            self.start_turn = peer.call("turn/start", params);
        } else if id == self.start_turn {
            self.turn_id = text(&result["turn"], "id").to_owned();
        }
        Ok(())
    }

    fn notification(&mut self, method: &str, params: &Value, turn: &mut Turn) -> Option<Value> {
        if method == "serverRequest/resolved" {
            return params.get("requestId").cloned();
        }
        let item = &params["item"];
        if method == "item/started" && item["type"] == "fileChange" {
            let changes = item["changes"].as_array().map_or(&[][..], Vec::as_slice);
            let detail = changes
                .iter()
                .map(|c| {
                    let kind = c["kind"].get("type").and_then(Value::as_str);
                    let (path, diff) = (text(c, "path"), text(c, "diff"));
                    format!("{} {path}\n{diff}", kind.unwrap_or("change"))
                })
                .collect::<Vec<_>>()
                .join("\n");
            if self.file_changes.len() >= MAX_TRACKED_FILE_CHANGES {
                self.file_changes.pop_front();
            }
            self.file_changes.push_back((
                text(item, "id").to_owned(),
                visible(&detail, MAX_DETAIL_BYTES),
            ));
        }
        // Helper agents have their own threads; only the main one answers the operator.
        if self.thread_id.is_empty() || text(params, "threadId") != self.thread_id {
            return None;
        }
        match method {
            "item/agentMessage/delta" => turn.say(sanitize_terminal_text(text(params, "delta"))),
            "item/completed" if item["type"] == "agentMessage" => {
                turn.say("\n".to_owned());
                turn.state.final_text = Some(sanitize_terminal_text(text(item, "text")));
            }
            "item/completed" => {
                for line in codex_activity(item) {
                    turn.did(line);
                }
            }
            "thread/tokenUsage/updated" => {
                let usage = &params["tokenUsage"];
                let count = |part: &str, key: &str| usage[part][key].as_u64().unwrap_or(0);
                let keys = [
                    ("input_tokens", "inputTokens"),
                    ("cached_input_tokens", "cachedInputTokens"),
                    ("output_tokens", "outputTokens"),
                    ("reasoning_output_tokens", "reasoningOutputTokens"),
                ];
                // Totals cover the whole thread; this turn is what was added to them.
                let before = self.usage_before.get_or_insert_with(|| {
                    keys.iter()
                        .map(|(out, key)| {
                            let n = count("total", key).saturating_sub(count("last", key));
                            ((*out).to_owned(), json!(n))
                        })
                        .collect::<Map<_, _>>()
                        .into()
                });
                turn.state.usage = Some(
                    keys.iter()
                        .map(|(out, key)| {
                            let n = count("total", key)
                                .saturating_sub(before[*out].as_u64().unwrap_or(0));
                            ((*out).to_owned(), json!(n))
                        })
                        .collect::<Map<_, _>>()
                        .into(),
                );
                turn.publish();
            }
            "error" => turn.state.result_error = params.get("error").cloned(),
            "turn/completed" => {
                let ended = &params["turn"];
                if ended["status"] == "completed" {
                    turn.finish("SUCCESS", None);
                } else {
                    let error = ended.get("error").filter(|e| e.is_object()).cloned();
                    turn.finish("ERROR", error);
                }
            }
            _ => {}
        }
        None
    }

    fn request(&mut self, method: &str, params: &Value) -> Ask {
        let access = |kind, title: &str, detail: String, allow_session| {
            Ask::Operator(ApprovalRequest {
                kind,
                title: title.to_owned(),
                detail: visible(&detail, MAX_DETAIL_BYTES),
                cwd: self.cwd_of(params),
                reason: visible(text(params, "reason"), MAX_FIELD_BYTES),
                allow_session,
            })
        };
        match method {
            "item/commandExecution/requestApproval" => Ask::Operator(self.command_request(params)),
            "item/fileChange/requestApproval" => {
                let id = text(params, "itemId");
                let mut detail = self
                    .file_changes
                    .iter()
                    .find(|(item, _)| item == id)
                    .map_or_else(
                        || "Codex did not list the files.".to_owned(),
                        |(_, d)| d.clone(),
                    );
                let root = text(params, "grantRoot");
                if !root.is_empty() {
                    detail = format!("Write access to: {root}\n{detail}");
                }
                access("file", "Change files", detail, true)
            }
            "item/permissions/requestApproval" => access(
                "access",
                "Get more access",
                describe(&params["permissions"]),
                true,
            ),
            "mcpServer/elicitation/request" if is_plain_confirmation(params) => access(
                "tool",
                &format!(
                    "Use a tool of '{}'",
                    visible(text(params, "serverName"), 200)
                ),
                format!(
                    "{}\n{}",
                    text(params, "message"),
                    describe(&params["_meta"])
                ),
                false,
            ),
            "mcpServer/elicitation/request" => {
                Ask::Reply(json!({ "action": "decline", "content": null }))
            }
            "item/tool/requestUserInput" => Ask::Reply(json!({ "answers": {} })),
            _ => Ask::Unsupported,
        }
    }

    fn decide(&self, method: &str, params: &Value, decision: ApprovalDecision) -> Value {
        let allowed = decision != ApprovalDecision::Deny;
        let session = decision == ApprovalDecision::AllowSession;
        match method {
            "item/permissions/requestApproval" => json!({
                "permissions": if allowed { params["permissions"].clone() } else { json!({}) },
                "scope": if session { "session" } else { "turn" },
            }),
            "mcpServer/elicitation/request" if allowed => {
                json!({ "action": "accept", "content": {} })
            }
            "mcpServer/elicitation/request" => json!({ "action": "decline", "content": null }),
            _ => json!({ "decision": match decision {
                ApprovalDecision::AllowOnce => "accept",
                ApprovalDecision::AllowSession => "acceptForSession",
                ApprovalDecision::Deny => "decline",
            }}),
        }
    }

    fn cancel(&mut self, peer: &mut Peer) {
        if !self.turn_id.is_empty() {
            peer.call(
                "turn/interrupt",
                json!({ "threadId": self.thread_id, "turnId": self.turn_id }),
            );
        }
    }
}

// Agent Client Protocol, used by Antigravity.

#[derive(Default)]
struct Acp {
    prompt: String,
    cwd: String,
    options: BTreeMap<String, String>,
    resume: Option<String>,
    team_server: Option<Value>,
    initialize: u64,
    open_session: u64,
    configure: u64,
    send_prompt: u64,
    session_id: String,
    settings: VecDeque<(&'static str, String)>,
    answer: String,
    new_segment: bool,
}

impl Acp {
    /// `gemini-x-low` selects the model `gemini-x` and the thinking level `low`.
    fn plan_settings(&mut self, session: &Value) -> Result<(), AdapterError> {
        let choices = |id: &str| -> Vec<&str> {
            session["configOptions"]
                .as_array()
                .into_iter()
                .flatten()
                .find(|o| o["id"] == id)
                .and_then(|o| o["options"].as_array())
                .into_iter()
                .flatten()
                .filter_map(|o| o["value"].as_str())
                .collect()
        };
        let mut wanted: Vec<(&'static str, String)> = Vec::new();
        let mut level = self.options.get("effort").cloned();
        if let Some(model) = self.options.get("model") {
            let known = choices("model");
            let short = model.rsplit_once('-').filter(|(base, suffix)| {
                known.contains(base) && choices("thought_level").contains(suffix)
            });
            match short {
                _ if known.contains(&model.as_str()) => wanted.push(("model", model.clone())),
                Some((base, suffix)) => {
                    wanted.push(("model", base.to_owned()));
                    level = level.or_else(|| Some(suffix.to_owned()));
                }
                None => {
                    return Err(AdapterError::invalid_option(
                        "option.model",
                        format!(
                            "Antigravity does not offer model '{model}'. Available: {}",
                            sanitize_for_diagnostics(&known.join(", "))
                        ),
                    ));
                }
            }
        }
        wanted.extend(level.map(|l| ("thought_level", l)));
        wanted.extend(self.options.get("mode").map(|m| ("mode", m.clone())));
        self.settings = wanted.into();
        Ok(())
    }

    fn next_step(&mut self, peer: &mut Peer, turn: &mut Turn) {
        if let Some((id, value)) = self.settings.pop_front() {
            self.configure = peer.call(
                "session/set_config_option",
                json!({ "sessionId": self.session_id, "configId": id, "value": value }),
            );
            return;
        }
        turn.prompt_sent = true;
        self.send_prompt = peer.call(
            "session/prompt",
            json!({
                "sessionId": self.session_id,
                "prompt": [{ "type": "text", "text": self.prompt }],
            }),
        );
    }
}

fn option_id<'a>(params: &'a Value, kind: &str) -> Option<&'a str> {
    params["options"]
        .as_array()?
        .iter()
        .find(|o| o["kind"] == kind)?["optionId"]
        .as_str()
}

impl Protocol for Acp {
    fn start(&mut self, peer: &mut Peer) {
        self.initialize = peer.call(
            "initialize",
            json!({
                "protocolVersion": 1,
                "clientCapabilities": {},
                "clientInfo": { "name": "batonloom", "version": env!("CARGO_PKG_VERSION") },
            }),
        );
    }

    fn response(
        &mut self,
        id: u64,
        result: Result<&Value, &Value>,
        peer: &mut Peer,
        turn: &mut Turn,
    ) -> Result<(), AdapterError> {
        let result = match result {
            Ok(r) => r,
            Err(e) => {
                turn.finish("ERROR", Some(e.clone()));
                return Ok(());
            }
        };
        if id == self.initialize {
            if result["protocolVersion"] != 1 {
                return Err(protocol("Antigravity uses an unsupported ACP version"));
            }
            let servers: Vec<Value> = self
                .team_server
                .iter()
                .map(|s| {
                    json!({
                        "name": "batonloom", "command": s["command"], "args": s["args"], "env": []
                    })
                })
                .collect();
            let mut params = json!({ "cwd": self.cwd, "mcpServers": servers });
            self.open_session = if let Some(session) = &self.resume {
                params["sessionId"] = json!(session);
                peer.call("session/resume", params)
            } else {
                peer.call("session/new", params)
            };
        } else if id == self.open_session {
            let new_id = text(result, "sessionId");
            self.session_id = match &self.resume {
                Some(resumed) if new_id.is_empty() => resumed.clone(),
                _ => new_id.to_owned(),
            };
            turn.session(&self.session_id)?;
            self.plan_settings(result)?;
            turn.publish();
            self.next_step(peer, turn);
        } else if id == self.configure {
            self.next_step(peer, turn);
        } else if id == self.send_prompt {
            turn.state.final_text = Some(std::mem::take(&mut self.answer));
            turn.state.usage = result["usage"].as_object().map(|u| {
                [
                    ("input_tokens", "inputTokens"),
                    ("cached_input_tokens", "cachedReadTokens"),
                    ("output_tokens", "outputTokens"),
                    ("reasoning_output_tokens", "thoughtTokens"),
                ]
                .into_iter()
                .filter_map(|(out, key)| Some((out.to_owned(), json!(u.get(key)?.as_u64()?))))
                .collect::<Map<_, _>>()
                .into()
            });
            match text(result, "stopReason") {
                "end_turn" => turn.finish("SUCCESS", None),
                other => turn.finish(
                    "ERROR",
                    Some(json!({ "message": format!("the turn stopped early: {other}") })),
                ),
            }
        }
        Ok(())
    }

    fn notification(&mut self, method: &str, params: &Value, turn: &mut Turn) -> Option<Value> {
        if method != "session/update"
            || !turn.prompt_sent
            || text(params, "sessionId") != self.session_id
        {
            return None;
        }
        let update = &params["update"];
        match text(update, "sessionUpdate") {
            "agent_message_chunk" => {
                let chunk = sanitize_terminal_text(text(&update["content"], "text"));
                // The text after the last tool call is the answer; earlier text is progress.
                if std::mem::take(&mut self.new_segment) && !self.answer.is_empty() {
                    self.answer.clear();
                    turn.say("\n".to_owned());
                }
                self.answer.push_str(&chunk);
                turn.say(chunk);
            }
            "tool_call" => {
                self.new_segment = true;
                let title = one_line(text(update, "title"));
                if !title.is_empty() {
                    turn.did(title);
                }
            }
            _ => {}
        }
        None
    }

    fn request(&mut self, method: &str, params: &Value) -> Ask {
        if method != "session/request_permission" || text(params, "sessionId") != self.session_id {
            return Ask::Unsupported;
        }
        let call = &params["toolCall"];
        let input = &call["rawInput"];
        // Linking the session to a participant already granted these tools, and the daemon
        // checks every call.
        if self.team_server.is_some()
            && call["name"] == "call_mcp_tool"
            && input["ServerName"] == "batonloom"
        {
            return Ask::Reply(self.decide(method, params, ApprovalDecision::AllowOnce));
        }
        let kind = match (text(call, "name"), text(call, "kind")) {
            ("call_mcp_tool", _) => "tool",
            (_, "execute") => "command",
            (_, "edit" | "delete" | "move") => "file",
            (_, "fetch") => "network",
            _ => "access",
        };
        let mut detail = if input.is_null() {
            describe(call)
        } else {
            describe(input)
        };
        let paths: Vec<&str> = call["locations"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|l| text(l, "path"))
            .filter(|p| !p.is_empty() && !detail.contains(p))
            .collect();
        if !paths.is_empty() {
            detail = format!("{}\n{detail}", paths.join("\n"));
        }
        Ask::Operator(ApprovalRequest {
            kind,
            title: visible(text(call, "title"), 200).replace('\n', " "),
            detail: visible(&detail, MAX_DETAIL_BYTES),
            cwd: visible(&self.cwd, MAX_FIELD_BYTES),
            reason: String::new(),
            // "Always" in this protocol may outlive the session, so it is not offered.
            allow_session: false,
        })
    }

    fn decide(&self, _method: &str, params: &Value, decision: ApprovalDecision) -> Value {
        let kind = if decision == ApprovalDecision::Deny {
            "reject_once"
        } else {
            "allow_once"
        };
        match option_id(params, kind) {
            Some(id) => json!({ "outcome": { "outcome": "selected", "optionId": id } }),
            None => json!({ "outcome": { "outcome": "cancelled" } }),
        }
    }

    fn cancel(&mut self, peer: &mut Peer) {
        peer.notify("session/cancel", json!({ "sessionId": self.session_id }));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn approval_text_shows_hidden_characters_and_states_cuts() {
        assert_eq!(visible("a\u{202e}b\r\nc", 100), "a\\u{202e}b\\u{d}\nc");
        assert!(visible(&"x".repeat(50), 10).ends_with("[cut: 40 more bytes]"));
    }

    #[test]
    fn codex_offers_session_scope_only_when_listed_and_answers_in_its_format() {
        let mut codex = Codex::default();
        let method = "item/commandExecution/requestApproval";
        let mut params = json!({ "command": "curl x", "cwd": "/w", "reason": "why",
            "availableDecisions": ["accept", "cancel"] });
        let Ask::Operator(r) = codex.request(method, &params) else {
            panic!()
        };
        assert_eq!(
            (r.kind, r.detail.as_str(), r.cwd.as_str()),
            ("command", "curl x", "/w")
        );
        assert!(!r.allow_session);
        params["availableDecisions"] = json!(["accept", "acceptForSession"]);
        params["networkApprovalContext"] = json!({ "host": "example.com", "protocol": "https" });
        let Ask::Operator(r) = codex.request(method, &params) else {
            panic!()
        };
        assert!(r.allow_session && r.detail.starts_with("https://example.com"));
        assert_eq!(r.kind, "network");
        assert_eq!(
            codex.decide(method, &params, ApprovalDecision::Deny)["decision"],
            "decline"
        );
        let access = "item/permissions/requestApproval";
        let wants = json!({ "permissions": { "network": { "enabled": true } } });
        let denied = codex.decide(access, &wants, ApprovalDecision::Deny);
        assert_eq!(denied["permissions"], json!({}));
    }

    #[test]
    fn acp_variant_uses_the_exact_id_or_a_supported_pair() {
        let mut acp = Acp::default();
        acp.options
            .insert("model".into(), "gemini-helium-xhigh".into());
        acp.plan_settings(
            &json!({"configOptions":[{"id":"model","options":[{"value":"gemini-helium-xhigh"}]}]}),
        )
        .unwrap();
        assert_eq!(
            acp.settings.pop_front().unwrap(),
            ("model", "gemini-helium-xhigh".into())
        );
        assert!(acp.settings.is_empty());
        acp.plan_settings(&json!({"configOptions":[{"id":"model","options":[{"value":"gemini-helium"}]},{"id":"thought_level","options":[{"value":"xhigh"}]}]})).unwrap();
        assert_eq!(
            acp.settings.pop_front().unwrap(),
            ("model", "gemini-helium".into())
        );
        assert_eq!(
            acp.settings.pop_front().unwrap(),
            ("thought_level", "xhigh".into())
        );
    }

    #[test]
    fn acp_allows_only_its_own_team_tool_without_asking() {
        let mut acp = Acp {
            session_id: "s".into(),
            ..Acp::default()
        };
        let ask = |server: &str| {
            json!({ "sessionId": "s",
                "toolCall": { "name": "call_mcp_tool", "kind": "execute", "title": "MCP",
                    "rawInput": { "ServerName": server, "ToolName": "task" } },
                "options": [{ "optionId": "a", "kind": "allow_once" },
                    { "optionId": "d", "kind": "reject_once" }] })
        };
        let method = "session/request_permission";
        assert!(matches!(
            acp.request(method, &ask("batonloom")),
            Ask::Operator(_)
        ));
        acp.team_server = Some(json!({}));
        assert!(matches!(
            acp.request(method, &ask("batonloom")),
            Ask::Reply(_)
        ));
        assert!(matches!(
            acp.request(method, &ask("other")),
            Ask::Operator(_)
        ));
        let no = acp.decide(method, &ask("other"), ApprovalDecision::Deny);
        assert_eq!(no["outcome"]["optionId"], "d");
    }

    #[test]
    fn codex_items_become_short_activity_lines() {
        let line = |item: Value| codex_activity(&item).join("|");
        let run = |code| json!({ "type": "commandExecution", "command": "cargo\ncheck", "status": "completed", "exitCode": code });
        assert_eq!(line(run(0)), "Ran cargo check");
        assert_eq!(line(run(2)), "Ran cargo check (exit 2)");
        assert_eq!(
            line(
                json!({ "type": "fileChange", "status": "completed", "changes": [
                { "path": "a.rs", "kind": { "type": "add" } },
                { "path": "b.rs", "kind": { "type": "update" } },
            ] })
            ),
            "Added a.rs|Edited b.rs"
        );
        assert_eq!(line(json!({ "type": "reasoning" })), "");
    }
}
