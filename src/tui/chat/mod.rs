//! The chat: one stream of messages in the ordinary terminal, `/` commands, and `@` agents.
//! Drawing and menus never send anything to a model.

mod activity;
pub mod draw;
mod pages;

use crate::tui::action::UiAction;
use crate::tui::inline::{InlineScreen, Live};
use crate::tui::state::{AppState, DraftBuffer, PersistState};
use crate::tui::team_view::{HandoffStep, TeamViewState};
use crate::tui::{TerminalGuard, approval_view, run_view};
use anyhow::Result;
use batonloom_core::{SessionId, SessionStatus};
use crossterm::event::{
    Event, KeyCode, KeyEvent, KeyEventKind, KeyModifiers, MouseButton, MouseEventKind, poll, read,
};
use draw::{Look, Paint, Row};
use pages::{Page, Pick};
use ratatui::text::{Line, Span};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::time::{Duration, Instant};

const RECENT: usize = 8;
const MAX_ACTIONS: usize = 30;
const MAX_DIFF_LINES: usize = 600;
/// A request that appears while the operator types does not take over the keyboard.
const TYPING: Duration = Duration::from_millis(1500);
/// A window that is being dragged is redrawn when it stops for this long.
const RESIZE_PAUSE: Duration = Duration::from_millis(80);
/// Longer actions show what they wait for.
const SLOW: Duration = Duration::from_millis(400);
const TRUNCATED: &str = " ... [truncated]";

pub struct Command {
    pub name: &'static str,
    pub hint: &'static str,
    /// Also available in the demo.
    demo: bool,
}

impl Command {
    fn shown(&self, ui: &AppState) -> bool {
        if ui.work_mode {
            self.name != "/retry"
        } else {
            self.demo
        }
    }
}

const fn cmd(name: &'static str, hint: &'static str, demo: bool) -> Command {
    Command { name, hint, demo }
}

pub const COMMANDS: &[Command] = &[
    cmd(
        "/new",
        "Add another agent, even from the same CLI: /new @codex",
        false,
    ),
    cmd("/agents", "Choose who gets your messages", true),
    cmd("/sessions", "Open an earlier conversation", true),
    cmd("/team", "Give one goal to a leader and workers", false),
    cmd("/start", "Go on with a team that stopped", false),
    cmd(
        "/handoff",
        "Pass an unfinished task to another agent",
        false,
    ),
    cmd(
        "/diff",
        "Show changed files. Also: /diff last, /diff unsaved",
        false,
    ),
    cmd("/stop", "Stop the current turn", false),
    cmd("/resume", "Continue the paused queue of this agent", false),
    cmd("/approvals", "Answer waiting permission requests", false),
    cmd("/history", "Print earlier messages of this agent", true),
    cmd("/role", "Join or leave a team as this agent", false),
    cmd("/attach", "Connect a CLI that you run yourself", false),
    cmd("/import", "Add your own CLI from a manifest file", false),
    cmd("/remove", "Stop this agent for good", false),
    cmd("/retry", "Save messages again after a storage error", true),
    cmd("/settings", "Agent settings, appearance and mouse", true),
    cmd(
        "/label",
        "Local nickname, e.g. /label @codex-2 Backend",
        false,
    ),
    cmd("/help", "Show commands and keys", true),
    cmd("/shutdown", "Stop the background daemon", false),
    cmd("/quit", "Close BatonLoom. Also: /exit", true),
];

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Settings {
    pub look: Option<Look>,
    #[serde(default)]
    pub mouse_always: bool,
    #[serde(default)]
    pub labels: BTreeMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Wait {
    Nothing,
    Sent(String),
    OpenHandoff(String),
    OpenStart,
    OpenRole,
    Team,
    TeamRun,
    Diff,
    Inspect,
    Allow,
    Add,
    Hint,
    History,
}

impl Wait {
    fn doing(&self) -> &'static str {
        match self {
            Self::Inspect => "Checking the program",
            Self::Allow => "Asking the CLI for its models",
            Self::Add => "Adding the agent",
            Self::Sent(_) => "Sending",
            Self::Diff => "Reading the changes",
            _ => "Waiting for the daemon",
        }
    }
}

/// State of the last action given to `run`.
#[derive(Debug, Clone, Copy, Default)]
pub struct Step {
    pub finished: bool,
    pub busy: bool,
}

pub struct Chat {
    label_target: Option<SessionId>,
    /// The background daemon runs on after the chat closes.
    pub keep_daemon: bool,
    settings: Settings,
    settings_path: Option<PathBuf>,
    pub paint: Paint,
    page: Page,
    selected: usize,
    /// Text typed on a page, for example a goal or a folder.
    text: DraftBuffer,
    wait: Wait,
    greeted: bool,
    printed: BTreeSet<String>,
    asked: BTreeSet<String>,
    /// Rows to print above the live block.
    out: Vec<Row>,
    hits: Vec<Option<usize>>,
    footer_line: Option<usize>,
    /// When the interface first saw a turn running.
    seen_running: BTreeMap<String, Instant>,
    /// The agent that took a task over; its next answer is drawn on the thread.
    baton: Option<SessionId>,
    /// The message that the open question is about.
    unsent: String,
    later: bool,
    armed: bool,
    /// The operator opened the request, so letters answer it.
    letters: bool,
    last_key: Option<Instant>,
    quit_armed: bool,
    /// Since when an action waits for the daemon.
    busy: Option<Instant>,
    recall: usize,
    /// Times on screen, in seconds.
    clock: Vec<u64>,
    note: String,
    width: usize,
}

impl Chat {
    /// `fixed` is an appearance from the command line. It is not saved.
    pub fn new(settings_path: Option<PathBuf>, fixed: Option<Look>, ascii: bool) -> Self {
        let mut settings: Settings = settings_path
            .as_ref()
            .and_then(|p| std::fs::read(p).ok())
            .and_then(|b| serde_json::from_slice(&b).ok())
            .unwrap_or_default();
        let no_color = std::env::var_os("NO_COLOR").is_some_and(|v| !v.is_empty());
        let fixed = fixed.or(no_color.then_some(Look::NoColor));
        let first = settings.look.is_none() && fixed.is_none();
        if fixed.is_some() {
            settings.look = fixed;
        }
        Self {
            label_target: None,
            paint: Paint {
                look: settings.look.unwrap_or_default(),
                ascii,
                exact: draw::exact_colors(),
            },
            settings,
            // A look forced from outside must not replace the saved choice.
            settings_path: settings_path.filter(|_| fixed.is_none()),
            page: if first { Page::FirstLook } else { Page::Chat },
            selected: 0,
            text: DraftBuffer::default(),
            wait: Wait::Nothing,
            greeted: false,
            keep_daemon: true,
            printed: BTreeSet::new(),
            asked: BTreeSet::new(),
            out: Vec::new(),
            hits: Vec::new(),
            footer_line: None,
            seen_running: BTreeMap::new(),
            baton: None,
            unsent: String::new(),
            later: false,
            armed: false,
            letters: false,
            last_key: None,
            quit_armed: false,
            recall: 0,
            busy: None,
            clock: Vec::new(),
            note: String::new(),
            width: 80,
        }
    }

    fn save_settings(&mut self) {
        let Some(path) = &self.settings_path else {
            return;
        };
        let text = serde_json::to_vec_pretty(&self.settings).unwrap_or_default();
        if let Err(e) = std::fs::write(path, text) {
            self.note = format!("The setting works now but was not saved: {e}");
        }
    }

    fn open(&mut self, page: Page) {
        self.page = page;
        self.selected = 0;
        self.note.clear();
    }

    fn say(&mut self, text: &str) {
        let p = self.paint;
        self.out
            .extend(draw::plain(text, p.dim(), "  ", self.width.max(40)));
        self.out.push(Line::default());
    }

    pub fn wants_mouse(&self, ui: &AppState) -> bool {
        ui.mouse_enabled && (self.settings.mouse_always || self.menu(ui).is_some())
    }

    /// True when a running timer needs a new frame.
    pub fn set_busy(&mut self, busy: bool) {
        self.busy = busy.then(|| self.busy.unwrap_or_else(Instant::now));
    }

    /// While an action runs, only typing and quitting work: lists show the state before it.
    fn blocked(&self, ui: &AppState, event: &Event) -> bool {
        if self.busy.is_none() {
            return false;
        }
        let typing = self.page == Page::Chat;
        match event {
            Event::Key(k) if k.modifiers.contains(KeyModifiers::CONTROL) => {
                !matches!(k.code, KeyCode::Char('c' | 'q')) && !typing
            }
            Event::Key(k) => {
                let edits = !matches!(k.code, KeyCode::Enter | KeyCode::Esc | KeyCode::Tab);
                !(typing && edits && !(self.armed && self.request_open(ui)))
            }
            Event::Paste(_) => !typing,
            _ => false,
        }
    }

    pub fn tick(&mut self, ui: &AppState) -> bool {
        // Printing moves the terminal back to the bottom, so a long turn is redrawn rarely:
        // otherwise nobody could scroll up and read.
        let step = |t: &Instant| match t.elapsed().as_secs() {
            s @ 0..10 => s,
            s @ 10..60 => s / 10 * 10,
            s => s / 60 * 60,
        };
        let turns = ui
            .turns
            .iter()
            .filter(|(_, t)| ui.work_mode && t.state == "may_have_been_sent");
        let mut now: Vec<u64> = turns
            .filter_map(|(id, _)| self.seen_running.get(id).map(step))
            .collect();
        if let Some(t) = self.busy.filter(|t| t.elapsed() >= SLOW) {
            now.push(t.elapsed().as_secs());
        }
        if now != self.clock {
            self.clock = now;
            return true;
        }
        false
    }

    // Input.

    pub fn event(&mut self, ui: &mut AppState, event: &Event) -> UiAction {
        pin_names(ui);
        ui.dirty = true;
        if self.blocked(ui, event) {
            return UiAction::None;
        }
        match event {
            // Holding Enter must not send a text or confirm the next question.
            Event::Key(key) if key.kind == KeyEventKind::Repeat && key.code == KeyCode::Enter => {
                UiAction::None
            }
            Event::Key(key) if key.kind != KeyEventKind::Release => self.key(ui, *key),
            Event::Paste(text) => {
                self.last_key = Some(Instant::now());
                self.selected = 0;
                let clean = text.replace("\r\n", "\n").replace('\r', "\n");
                if self.page.has_text() {
                    self.text.push_str(&clean.replace('\n', " "));
                } else if self.page == Page::Chat {
                    self.armed = false;
                    draft(ui).push_str(&clean);
                }
                UiAction::None
            }
            _ => UiAction::None,
        }
    }

    /// `line` is the row of the live block under the pointer.
    pub fn mouse(
        &mut self,
        ui: &mut AppState,
        kind: MouseEventKind,
        line: Option<usize>,
    ) -> UiAction {
        if self.busy.is_some() {
            return UiAction::None;
        }
        let count = self.menu(ui).map_or(0, |m| m.items.len());
        match kind {
            MouseEventKind::ScrollUp => self.selected = self.selected.saturating_sub(1),
            MouseEventKind::ScrollDown if self.selected + 1 < count => self.selected += 1,
            MouseEventKind::Down(MouseButton::Left) => {
                let item = line.and_then(|l| self.hits.get(l).copied().flatten());
                if let Some(item) = item {
                    self.selected = item;
                    ui.dirty = true;
                    // The first click while typing only opens the request.
                    if self.request_open(ui) && !self.armed {
                        self.arm(ui);
                        return UiAction::None;
                    }
                    return self.activate(ui);
                }
                if line.is_some() && line == self.footer_line && draft(ui).is_empty() {
                    draft(ui).push_str("/");
                    self.selected = 0;
                }
            }
            _ => return UiAction::None,
        }
        ui.dirty = true;
        UiAction::None
    }

    fn key(&mut self, ui: &mut AppState, key: KeyEvent) -> UiAction {
        let ctrl = key.modifiers.contains(KeyModifiers::CONTROL);
        ui.status_hint.clear();
        let quit_armed = std::mem::take(&mut self.quit_armed);
        if ctrl && matches!(key.code, KeyCode::Char('c' | 'q')) {
            let has_text = self.page == Page::Chat && !draft(ui).text.is_empty();
            if key.code == KeyCode::Char('c') && !quit_armed {
                if has_text {
                    draft(ui).take();
                }
                self.quit_armed = true;
                self.note = "Press Ctrl+C again to quit.".to_owned();
                return UiAction::None;
            }
            ui.should_quit = true;
            return UiAction::Quit;
        }
        if quit_armed {
            self.note.clear();
        }
        if self.request_open(ui) {
            let typing = !self.letters && matches!(key.code, KeyCode::Char(_));
            if self.armed && typing {
                self.armed = false;
            }
            if self.armed {
                return self.approval_key(ui, key);
            }
            if key.code == KeyCode::Tab {
                self.arm(ui);
                self.letters = true;
                return UiAction::None;
            }
        }
        self.last_key = Some(Instant::now());
        if self.page.has_text() {
            return self.text_key(ui, key);
        }
        let menu = self.menu(ui).map_or(0, |m| m.items.len());
        match key.code {
            KeyCode::Up if menu > 0 => {
                self.selected = (self.selected.min(menu - 1) + menu - 1) % menu;
            }
            KeyCode::Down if menu > 0 => {
                self.selected = (self.selected.min(menu - 1) + 1) % menu;
            }
            KeyCode::Enter
                if menu > 0
                    && !newline(key)
                    && self.selected == 0
                    && inline_mention(ui).is_some_and(|n| find_agent(ui, n).is_some())
                    && self.page == Page::Chat
                    && !self.request_open(ui) =>
            {
                return self.submit(ui);
            }
            KeyCode::Enter if menu > 0 && !newline(key) => return self.activate(ui),
            KeyCode::Char(' ') if self.page != Page::Chat && menu > 0 => return self.activate(ui),
            KeyCode::Esc if self.page != Page::Chat => self.close(ui),
            _ if self.page != Page::Chat => {}
            KeyCode::Tab if menu > 0 => self.complete(ui),
            KeyCode::Tab => next_agent(ui),
            KeyCode::Esc if menu > 0 => {
                clear_completion(ui);
            }
            KeyCode::Esc => return self.stop_turn(ui),
            KeyCode::Char('d') if ctrl && draft(ui).text.is_empty() => {
                ui.should_quit = true;
                return UiAction::Quit;
            }
            KeyCode::Enter if !newline(key) => return self.submit(ui),
            KeyCode::Up | KeyCode::Down if !draft(ui).text.contains('\n') => {
                self.recall(ui, key.code == KeyCode::Up);
            }
            _ => {
                edit(draft(ui), key, true);
                self.selected = 0;
                self.recall = 0;
            }
        }
        UiAction::None
    }

    fn text_key(&mut self, ui: &mut AppState, key: KeyEvent) -> UiAction {
        match key.code {
            KeyCode::Esc => {
                self.close(ui);
                UiAction::None
            }
            KeyCode::Enter => self.text_done(ui),
            _ => {
                edit(&mut self.text, key, false);
                UiAction::None
            }
        }
    }

    fn recall(&mut self, ui: &mut AppState, older: bool) {
        let mine: Vec<String> = ui
            .chats
            .get(&ui.selected_chat)
            .into_iter()
            .flatten()
            .filter(|e| e.is_user)
            .map(|e| e.text.clone())
            .collect();
        self.recall = if older {
            (self.recall + 1).min(mine.len())
        } else {
            self.recall.saturating_sub(1)
        };
        let text = match self.recall {
            0 => String::new(),
            n => mine[mine.len() - n].clone(),
        };
        let d = draft(ui);
        d.take();
        d.push_str(&text);
    }

    fn complete(&mut self, ui: &mut AppState) {
        let Some(menu) = self.menu(ui) else {
            return;
        };
        if let Some(item) = menu.items.get(self.selected.min(menu.items.len() - 1)) {
            let text = format!("{} ", item.label);
            clear_completion(ui);
            draft(ui).push_str(&text);
        }
    }

    fn submit(&mut self, ui: &mut AppState) -> UiAction {
        self.recall = 0;
        let text = draft(ui).text.clone();
        if text.trim().is_empty() {
            return UiAction::None;
        }
        if text.starts_with('/') {
            draft(ui).take();
            let (name, arg) = text.split_once(char::is_whitespace).unwrap_or((&text, ""));
            let name = if name == "/exit" { "/quit" } else { name };
            let known = COMMANDS.iter().find(|c| c.name == name && c.shown(ui));
            return match known {
                Some(c) => self.command(ui, c.name, arg.trim()),
                None => {
                    self.say(&format!(
                        "There is no command {name}. Type / to see all commands. To send this text to an agent, put a space before it."
                    ));
                    UiAction::None
                }
            };
        }
        let mut body = text.as_str();
        if let Some((name, rest)) = text
            .trim_start()
            .strip_prefix('@')
            .and_then(|t| t.split_once(char::is_whitespace))
        {
            let Some(id) = find_agent(ui, name.trim_end_matches([',', ':'])) else {
                self.note = format!("There is no agent @{name}. Type @ to see all agents.");
                return UiAction::None;
            };
            body = rest;
            draft(ui).take();
            select(ui, &id);
        }
        let body = body.trim_end().to_owned();
        draft(ui).take();
        if body.trim().is_empty() {
            return UiAction::None;
        }
        let target = ui.selected_chat.clone();
        if !ui.sessions.iter().any(|s| s.id == target) {
            draft(ui).push_str(&body);
            self.note = "Add an agent first: type /new.".to_owned();
            return UiAction::None;
        }
        if stopped(ui, &target) {
            draft(ui).push_str(&body);
            self.note = "This agent was removed. Type @ to choose another one.".to_owned();
            return UiAction::None;
        }
        self.note.clear();
        if ui.work_mode {
            let mentions = explicit_agents(&body);
            let mut named = Vec::new();
            for name in &mentions {
                let Some(id) = find_agent(ui, name) else {
                    draft(ui).push_str(&body);
                    self.note = format!(
                        "No active agent @{name}. Type /agents to check names. Nothing sent."
                    );
                    return UiAction::None;
                };
                if id != target && !named.contains(&id) {
                    named.push(id);
                }
            }
            if mentions.is_empty() {
                named = named_agents(ui, &target, &body);
            }
            if ui.team_running && !named.is_empty() {
                if mentions.is_empty() {
                    return self.send(target, body);
                }
                draft(ui).push_str(&body);
                self.note =
                    "A team is already running. Wait for it to finish. Nothing sent.".into();
                return UiAction::None;
            }
            if run_view::together(ui, &target, &named, &body) {
                self.unsent = body;
                self.open(Page::Together);
                return UiAction::None;
            }
            if !named.is_empty() && !mentions.is_empty() {
                draft(ui).push_str(&body);
                self.note = "Nothing sent. Use available agents in the same Git project with separate worktrees and a goal of up to 2,000 characters.".into();
                return UiAction::None;
            }
            if let Some(hint) = other_agent_hint(ui, &target, &body) {
                self.say(&hint);
            }
        }
        self.send(target, body)
    }

    fn send(&mut self, target: SessionId, text: String) -> UiAction {
        self.wait = Wait::Sent(text.clone());
        UiAction::SendHumanMessage { target, text }
    }

    fn stop_turn(&mut self, ui: &mut AppState) -> UiAction {
        // A working agent whose turn is not sent yet is starting its oldest waiting turn.
        let running = |sid: &SessionId| {
            let starting = ui
                .sessions
                .iter()
                .any(|s| &s.id == sid && s.status == SessionStatus::Working);
            ui.turns
                .iter()
                .filter(|(_, t)| &t.session_id == sid)
                .filter_map(|(id, t)| match t.state.as_str() {
                    "may_have_been_sent" => Some((0, t.created, id)),
                    "prepared" | "queued" if starting => Some((1, t.created, id)),
                    _ => None,
                })
                .min()
                .map(|(_, _, id)| (id.clone(), sid.clone()))
        };
        // The current agent first, then any other one that is working.
        let turn =
            running(&ui.selected_chat).or_else(|| ui.sessions.iter().find_map(|s| running(&s.id)));
        match turn {
            Some((turn_id, session_id)) => {
                self.note = format!("Stopping {}.", handle(ui, &session_id));
                UiAction::CancelTurn {
                    session_id: session_id.as_str().to_owned(),
                    turn_id,
                }
            }
            None => UiAction::None,
        }
    }

    fn edit_model(&mut self, ui: &mut AppState, id: &SessionId) -> UiAction {
        let Some(kind) = ui
            .sessions
            .iter()
            .find(|s| s.id == *id && crate::adapters::info::supported(&s.client_kind))
            .and_then(|s| {
                ui.agent_kinds
                    .iter()
                    .position(|k| k.adapter_id == s.client_kind)
            })
        else {
            self.note = "Choose a managed Codex or Antigravity agent.".into();
            return UiAction::None;
        };
        ui.new_agent = crate::tui::state::NewAgent {
            kind,
            editing: Some((id.as_str().to_owned(), String::new(), 0)),
            ..Default::default()
        };
        self.wait = Wait::Allow;
        UiAction::AllowNewAgent
    }

    fn begin_label(&mut self, id: SessionId) {
        self.text = DraftBuffer::default();
        if let Some(old) = self.settings.labels.get(id.as_str()) {
            self.text.push_str(old);
        }
        self.label_target = Some(id);
        self.open(Page::Label);
    }

    fn save_label(&mut self, id: &SessionId, raw: &str) {
        let label = crate::adapters::sanitize_terminal_text(raw)
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ");
        if label.chars().count() > 32 {
            self.note = "Use up to 32 characters for a label.".into();
            return;
        }
        if label.is_empty() {
            self.settings.labels.remove(id.as_str());
        } else {
            self.settings.labels.insert(id.as_str().to_owned(), label);
        }
        self.label_target = None;
        self.open(Page::Chat);
        self.save_settings();
    }

    fn command(&mut self, ui: &mut AppState, name: &str, arg: &str) -> UiAction {
        self.note.clear();
        self.selected = 0;
        match name {
            "/quit" | "/exit" => {
                ui.should_quit = true;
                return UiAction::Quit;
            }
            "/help" => self.help(ui),
            "/label" => {
                let (id, label) = if let Some(named) = arg.strip_prefix('@') {
                    let (name, label) =
                        named.split_once(char::is_whitespace).unwrap_or((named, ""));
                    let Some(id) = find_agent(ui, name) else {
                        self.note = "Unknown agent. Type /agents to see active names.".into();
                        return UiAction::None;
                    };
                    (id, label)
                } else {
                    (ui.selected_chat.clone(), arg)
                };
                if !ui.sessions.iter().any(|s| s.id == id && !stopped(ui, &id)) {
                    self.note = "Select an active agent first.".into();
                } else if label.is_empty() {
                    self.begin_label(id);
                } else {
                    self.save_label(&id, label);
                }
            }
            "/settings" if !arg.is_empty() && ui.work_mode => {
                let Some(id) = find_agent(ui, arg.trim_start_matches('@')) else {
                    self.note = "Choose an active agent from /agents.".into();
                    return UiAction::None;
                };
                return self.edit_model(ui, &id);
            }
            "/settings" => self.open(Page::Settings),
            "/agents" => self.open(Page::Agents),
            "/sessions" => {
                if ui.sessions.is_empty() {
                    self.say("There are no sessions yet. Type /new to add an agent.");
                } else {
                    self.open(Page::Sessions);
                }
            }
            "/new" => {
                if !arg.is_empty() {
                    let source = find_agent(ui, arg.trim_start_matches('@'));
                    let cli = ui
                        .sessions
                        .iter()
                        .find(|s| Some(&s.id) == source.as_ref())
                        .map(|s| s.client_kind.as_str())
                        .unwrap_or(arg);
                    if let Some(n) = ui.agent_kinds.iter().position(|k| k.adapter_id == cli) {
                        self.choose_cli(ui, n);
                    } else {
                        self.note = "Unknown CLI or agent. Type /new to choose a CLI.".into();
                    }
                    return UiAction::None;
                }
                ui.new_agent = Default::default();
                self.open(Page::NewKind);
            }
            "/stop" => {
                let action = self.stop_turn(ui);
                if action == UiAction::None {
                    self.note = "No agent is working.".to_owned();
                }
                return action;
            }
            "/resume" => {
                self.wait = Wait::Hint;
                return UiAction::ResumeQueue;
            }
            "/retry" => return UiAction::RetryStorageWrites,
            "/history" => {
                self.wait = Wait::History;
                return UiAction::LoadHistory;
            }
            "/approvals" => {
                if ui.approval_view.items.is_empty() {
                    self.note = "No permission requests are waiting.".to_owned();
                } else {
                    self.later = false;
                    self.arm(ui);
                    self.letters = true;
                }
            }
            "/import" if arg.is_empty() => {
                draft(ui).push_str("/import ");
                self.note = "Type the path of the manifest file.".to_owned();
            }
            "/import" => {
                self.wait = Wait::Hint;
                return UiAction::ImportManifest {
                    path: arg.to_owned(),
                };
            }
            "/attach" => self.open(Page::Attach),
            "/remove" => self.open(Page::Remove),
            "/shutdown" => self.open(Page::Shutdown),
            "/diff" => {
                use crate::tui::state::DiffMode;
                let id = ui.selected_chat.as_str().to_owned();
                ui.diff_view.reset_for_session(id);
                ui.diff_view.patch_loaded = true;
                ui.diff_view.mode = match arg {
                    "last" => DiffMode::SnapshotToSnapshot,
                    "unsaved" => DiffMode::LatestToUnverified,
                    _ => DiffMode::BaseToLatest,
                };
                self.wait = Wait::Diff;
                return UiAction::DiffRefresh;
            }
            "/team" => {
                run_view::open(ui);
                if ui.run_view.rows.len() < 2 {
                    self.say("A team needs at least two free agents of one project, each with its own copy of the project. Add them with /new.");
                } else if arg.is_empty() {
                    self.text = DraftBuffer::default();
                    let goal = std::mem::take(&mut ui.run_view.goal);
                    self.text.push_str(&goal);
                    self.open(Page::Goal);
                } else {
                    ui.run_view.goal.clear();
                    ui.run_view.paste(arg);
                    self.open(Page::Team);
                }
            }
            "/start" | "/handoff" | "/role" => {
                let mut sid = ui.selected_chat.clone();
                let in_team =
                    |id: &SessionId| ui.session_meta.get(id).is_some_and(|m| m.team.is_some());
                if name == "/start" && !in_team(&sid) {
                    let member = ui.sessions.iter().find(|s| in_team(&s.id));
                    sid = member.map_or(sid, |s| s.id.clone());
                }
                ui.team_view = TeamViewState {
                    session_id: sid.as_str().to_owned(),
                    ..TeamViewState::default()
                };
                self.wait = match name {
                    "/start" => Wait::OpenStart,
                    "/role" => Wait::OpenRole,
                    _ => Wait::OpenHandoff(arg.trim_start_matches('@').to_owned()),
                };
                return UiAction::TeamRefresh;
            }
            _ => {}
        }
        UiAction::None
    }

    fn help(&mut self, ui: &AppState) {
        let p = self.paint;
        for c in COMMANDS.iter().filter(|c| c.shown(ui)) {
            self.out.push(Line::from(vec![
                Span::styled(format!("  {:<12}", c.name), p.accent()),
                Span::styled(c.hint, p.dim()),
            ]));
        }
        self.out.push(Line::default());
        for (key, what) in [
            ("Enter", "Send. Alt+Enter or Ctrl+J starts a new line"),
            ("Tab", "Next agent"),
            ("Up, Down", "Your earlier messages"),
            ("Esc", "Close a list, or stop the working agent"),
            ("Ctrl+C", "Clear the text. Twice: quit"),
        ] {
            self.out.push(Line::from(vec![
                Span::styled(format!("  {key:<12}"), p.bold()),
                Span::styled(what, p.dim()),
            ]));
        }
        self.out.push(Line::default());
    }

    // Permission requests.

    fn request_open(&self, ui: &AppState) -> bool {
        self.page == Page::Chat && !self.later && !ui.approval_view.items.is_empty()
    }

    fn arm(&mut self, ui: &mut AppState) {
        self.armed = true;
        self.letters = false;
        self.selected = 0;
        ui.approval_view.shown_since = Some(Instant::now());
    }

    fn approval_key(&mut self, ui: &mut AppState, key: KeyEvent) -> UiAction {
        let count = self.menu(ui).map_or(1, |m| m.items.len());
        match key.code {
            KeyCode::Up => self.selected = (self.selected + count - 1) % count,
            KeyCode::Down => self.selected = (self.selected + 1) % count,
            KeyCode::PageUp => {
                ui.approval_view.scroll = ui.approval_view.scroll.saturating_sub(8);
            }
            KeyCode::PageDown => ui.approval_view.scroll += 8,
            KeyCode::Enter => return self.activate(ui),
            KeyCode::Esc => {
                self.later = true;
                self.armed = false;
            }
            KeyCode::Char(c) if key.modifiers.is_empty() => {
                return approval_view::act(ui, c);
            }
            _ => {}
        }
        UiAction::None
    }

    // Results of daemon calls.

    pub fn after(&mut self, ui: &mut AppState) {
        let wait = std::mem::replace(&mut self.wait, Wait::Nothing);
        if wait == Wait::Nothing {
            return;
        }
        ui.dirty = true;
        let p = self.paint;
        match wait {
            Wait::Nothing => {}
            Wait::Sent(text) => {
                if ui.status_hint.starts_with("Send failed") && draft(ui).text.is_empty() {
                    draft(ui).push_str(&text);
                }
            }
            Wait::Hint => self.say(&std::mem::take(&mut ui.status_hint)),
            Wait::OpenStart if ui.team_view.waiting.is_empty() => {
                self.say("Nothing is waiting for a team. Use /team to give agents a goal.");
            }
            Wait::OpenStart => self.open(Page::Start),
            Wait::OpenRole => self.open(Page::Role),
            Wait::OpenHandoff(name) => {
                if ui.team_view.unfinished.is_none() {
                    let who = handle(ui, &ui.selected_chat);
                    self.say(&format!("{who} has no unfinished task."));
                    return;
                }
                self.open(Page::Handoff);
                let target = find_agent(ui, &name);
                if let Some(menu) = self.menu(ui) {
                    self.selected = menu
                        .items
                        .iter()
                        .position(|i| match i.pick {
                            Pick::HandoffTo(n) => {
                                ui.team_view.candidates[n].session.as_ref().is_some_and(
                                    |(id, _)| target.as_ref().is_some_and(|t| t.as_str() == id),
                                )
                            }
                            _ => false,
                        })
                        .unwrap_or(0);
                }
            }
            Wait::Team => {
                let done = ui.team_view.status_line.clone();
                if ui.team_view.step == HandoffStep::Unverified {
                    self.note = done;
                    self.selected = 0;
                    return;
                }
                if self.page == Page::Handoff && done.starts_with("Handed off") {
                    self.draw_handoff(ui, &done);
                } else {
                    self.say(&done);
                }
                self.open(Page::Chat);
            }
            Wait::TeamRun => {
                if ui.run_view.status_line.is_empty() {
                    self.open(Page::Chat);
                    let text = std::mem::take(&mut ui.status_hint);
                    self.say(&text);
                } else {
                    self.note = ui.run_view.status_line.clone();
                }
            }
            Wait::Inspect => {
                if ui.new_agent.error.is_empty() {
                    self.open(Page::NewTrust);
                } else {
                    self.note = ui.new_agent.error.clone();
                }
            }
            Wait::Allow => {
                if ui.new_agent.error.is_empty() {
                    self.open(Page::NewOptions);
                } else {
                    self.note = ui.new_agent.error.clone();
                }
            }
            Wait::Add => {
                if ui.new_agent.error.is_empty() {
                    if let Some((sid, _, _)) = &ui.new_agent.editing {
                        let name = handle(ui, &SessionId::new(sid.as_str()));
                        self.open(Page::Chat);
                        self.say(&format!(
                            "Saved settings for @{name}. They apply on its next turn."
                        ));
                        ui.new_agent = Default::default();
                        return;
                    }
                    if let Some(id) = ui.sessions.last().map(|s| s.id.clone())
                        && !ui.new_agent.session_id.is_empty()
                    {
                        let id = ui
                            .sessions
                            .iter()
                            .find(|s| s.id.as_str() == ui.new_agent.session_id)
                            .map_or(id, |s| s.id.clone());
                        select(ui, &id);
                    }
                    self.open(Page::Chat);
                    let who = handle(ui, &ui.selected_chat);
                    self.say(&format!("Added {who}. Your next message goes to it."));
                } else {
                    self.note = ui.new_agent.error.clone();
                }
            }
            Wait::Diff => self.print_diff(ui),
            Wait::History => {
                let sid = ui.selected_chat.clone();
                let ids: Vec<String> = ui
                    .chats
                    .get(&sid)
                    .into_iter()
                    .flatten()
                    .map(|e| e.id.clone())
                    .collect();
                let who = handle(ui, &sid);
                if ids.is_empty() {
                    self.say(&format!("{who} has no messages yet."));
                    return;
                }
                self.out
                    .push(Line::styled(format!("  Messages of {who}"), p.bold()));
                self.out.push(Line::default());
                for id in ids {
                    self.printed.remove(&id);
                }
            }
        }
    }

    fn draw_handoff(&mut self, ui: &AppState, done: &str) {
        let p = self.paint;
        let target = ui
            .team_view
            .candidates
            .get(ui.team_view.selected)
            .and_then(|c| c.session.as_ref())
            .map(|(id, _)| SessionId::new(id.as_str()));
        let Some(target) = target else {
            return;
        };
        let from = handle(ui, &SessionId::new(ui.team_view.session_id.as_str()));
        let to = handle(ui, &target);
        self.out.push(Line::from(vec![
            Span::styled(p.bullet(), p.dim()),
            Span::styled(from.clone(), p.bold()),
            Span::styled(format!("{}stopped", p.dot()), p.dim()),
        ]));
        self.out.push(Line::styled(p.thread(), p.accent()));
        self.out.push(Line::from(vec![
            Span::styled(p.thread_turn(), p.accent()),
            Span::styled(to, p.bold()),
            Span::styled(" takes over with the files and the checkpoint", p.dim()),
        ]));
        if !done.starts_with("Handed off. ") {
            let pre = [Span::styled(p.thread(), p.accent())];
            self.out
                .extend(draw::wrap(&[(done, p.error())], &pre, &pre, 100));
        }
        self.out.push(Line::default());
        self.baton = Some(target);
    }

    fn print_diff(&mut self, ui: &AppState) {
        let p = self.paint;
        let d = &ui.diff_view;
        let who = handle(ui, &SessionId::new(d.session_id.as_str()));
        if d.files.is_empty() {
            let why = if d.endpoint_line.is_empty() {
                d.status_line.clone()
            } else {
                format!("{who} has not changed any files.")
            };
            self.say(&why);
            return;
        }
        self.out.push(Line::from(vec![
            Span::styled(p.bullet(), p.dim()),
            Span::styled(who, p.bold()),
            Span::styled(format!(" changed {} file(s)", d.total_files), p.dim()),
        ]));
        for f in &d.files {
            let count = |n: Option<u64>| n.map_or_else(|| "?".to_owned(), |n| n.to_string());
            let mut spans = vec![Span::raw(format!("  {} {}  ", f.status, f.path))];
            if f.binary {
                spans.push(Span::styled("binary", p.dim()));
            } else {
                spans.push(Span::styled(format!("+{} ", count(f.added_lines)), p.ok()));
                spans.push(Span::styled(
                    format!("-{}", count(f.deleted_lines)),
                    p.error(),
                ));
            }
            self.out.push(Line::from(spans));
        }
        self.out.push(Line::default());
        let patch = crate::adapters::sanitize_terminal_text(&d.patch);
        let total = patch.lines().count();
        let width = self.width;
        for line in patch.lines().take(MAX_DIFF_LINES) {
            let pre = [Span::raw("  ")];
            let style = draw::diff_style(line, p);
            let rows = draw::wrap(&[(line, style)], &pre, &pre, width);
            self.out.extend(draw::fill(rows, width));
        }
        if d.files_truncated || d.diff_truncated || total > MAX_DIFF_LINES {
            self.say("The diff is longer than shown here.");
        }
        self.out.push(Line::default());
    }

    // Output.

    /// Rows to print once, and the block that stays below them.
    pub fn view(&mut self, ui: &mut AppState, width: u16, height: u16) -> (Vec<Row>, Live) {
        pin_names(ui);
        let p = self.paint;
        let width = usize::from(width).max(20);
        self.width = width;
        // Settings of a request on screen: answer only after a pause in typing.
        if self.request_open(ui) {
            let idle = self.last_key.is_none_or(|t| t.elapsed() > TYPING);
            if !self.armed && idle && draft(ui).text.is_empty() {
                self.arm(ui);
            }
            if self.armed {
                ui.approval_view
                    .shown_since
                    .get_or_insert_with(Instant::now);
            }
        } else if ui.approval_view.items.is_empty() {
            self.later = false;
            self.armed = false;
        }
        for (id, t) in &ui.turns {
            if t.state == "may_have_been_sent" {
                self.seen_running
                    .entry(id.clone())
                    .or_insert_with(Instant::now);
            }
        }
        let mut rows = Vec::new();
        if self.page != Page::FirstLook {
            if !self.greeted {
                self.greet(ui, &mut rows);
            }
            rows.append(&mut self.out);
            self.finished(ui, width, &mut rows);
            for text in std::mem::take(&mut ui.notices) {
                for line in text.lines() {
                    rows.extend(draw::plain(line, p.ok(), "  ", width));
                }
                rows.push(Line::default());
            }
        }
        // The terminal is the last guard: every printed row must fit into one line.
        let rows = rows.into_iter().flat_map(|r| refit(r, width)).collect();
        (rows, self.live(ui, width, usize::from(height)))
    }

    fn greet(&mut self, ui: &AppState, rows: &mut Vec<Row>) {
        self.greeted = true;
        let p = self.paint;
        let folder = std::env::current_dir().map_or(String::new(), |d| d.display().to_string());
        let names: Vec<String> = handles(ui)
            .into_iter()
            .filter(|(id, _)| !stopped(ui, id))
            .map(|(_, n)| n)
            .collect();
        let about = [
            if ui.demo_mode {
                (
                    format!("{}{}DEMO, no AI model", env!("CARGO_PKG_VERSION"), p.dot()),
                    p.warn(),
                )
            } else {
                (env!("CARGO_PKG_VERSION").to_owned(), p.dim())
            },
            (folder, p.dim()),
            if names.is_empty() {
                ("No agents yet. Type /new to add one.".to_owned(), p.bold())
            } else {
                (format!("Agents: {}", names.join(", ")), p.dim())
            },
        ];
        rows.extend(draw::logo(&about, p, self.width));
        if ui.sessions.len() > names.len() {
            rows.push(Line::styled("  Earlier conversations: /sessions", p.dim()));
        }
        rows.push(Line::default());

        let all = self.ready(ui);
        if all.len() > RECENT {
            rows.push(Line::styled("  Earlier messages: /history", p.dim()));
            rows.push(Line::default());
            for e in &all[..all.len() - RECENT] {
                self.printed.insert(e.id.clone());
            }
        }
    }

    /// Complete messages that are not printed yet, oldest first.
    fn ready(&self, ui: &AppState) -> Vec<Piece> {
        let mut out = Vec::new();
        for (sid, list) in &ui.chats {
            for (n, e) in list.iter().enumerate() {
                let turn =
                    e.id.rsplit_once(':')
                        .and_then(|(id, _)| ui.turns.get(id).map(|t| (id, t)));
                let done = match turn {
                    Some((_, t)) => t.done(),
                    None => ui.demo_mode,
                };
                if self.printed.contains(&e.id) || !(done || e.is_user) {
                    continue;
                }
                out.push(Piece {
                    at: (turn.map_or(0, |(_, t)| t.created), n, !e.is_user),
                    id: e.id.clone(),
                    turn: turn.map(|(id, _)| id.to_owned()),
                    session: sid.clone(),
                    mine: e.is_user,
                    text: e.text.clone(),
                    label: e.timestamp_label.clone(),
                    failed: match &e.persist_state {
                        PersistState::Failed(why) => Some(why.clone()),
                        _ => None,
                    },
                });
            }
        }
        // A cancelled turn can end without any answer.
        for (id, t) in ui.turns.iter().filter(|(_, t)| t.done()) {
            let answer = format!("{id}:a");
            let known = ui
                .chats
                .get(&t.session_id)
                .is_some_and(|l| l.iter().any(|e| e.id == answer));
            if !known && !self.printed.contains(&answer) {
                out.push(Piece {
                    at: (t.created, usize::MAX, true),
                    id: answer,
                    turn: Some(id.clone()),
                    session: t.session_id.clone(),
                    mine: false,
                    text: String::new(),
                    label: String::new(),
                    failed: Some(t.state.clone()),
                });
            }
        }
        out.sort_by_key(|e| e.at);
        out
    }

    fn finished(&mut self, ui: &mut AppState, width: usize, rows: &mut Vec<Row>) {
        let p = self.paint;
        let many = ui.sessions.len() > 1;
        for e in self.ready(ui) {
            let own = if e.mine {
                activity::own_message(&e.text)
            } else {
                None
            };
            if own.is_none() && e.text.ends_with(TRUNCATED) && self.asked.insert(e.id.clone()) {
                ui.want_text.insert(e.id);
                continue;
            }
            self.printed.insert(e.id.clone());
            if !e.mine && self.note.starts_with("Stopping ") {
                self.note.clear();
            }
            let name = handle(ui, &e.session);
            if let Some(what) = own {
                let text = format!("{name} {what}");
                let first = [Span::styled(p.arrow(), p.accent())];
                rows.extend(draw::wrap(
                    &[(&text, p.dim())],
                    &first,
                    &[Span::raw("  ")],
                    width,
                ));
                rows.push(Line::default());
                continue;
            }
            if e.mine {
                rows.extend(draw::mine(&e.text, if many { &name } else { "" }, p, width));
                if let Some(why) = &e.failed {
                    rows.extend(draw::plain(
                        &format!("Not saved: {why}. Type /retry."),
                        p.error(),
                        "  ",
                        width,
                    ));
                }
                rows.push(Line::default());
                continue;
            }
            let on_thread = self.baton.as_ref() == Some(&e.session);
            if on_thread {
                self.baton = None;
            }
            let gutter = if on_thread {
                [Span::styled(p.thread(), p.accent())]
            } else {
                [Span::raw("  ")]
            };
            let first = if on_thread { p.thread() } else { p.bullet() };
            rows.push(Line::from(vec![
                Span::styled(first, if on_thread { p.accent() } else { p.dim() }),
                Span::styled(name, p.bold()),
            ]));
            let actions = e.turn.as_ref().and_then(|t| ui.activity.remove(t));
            if let Some(actions) = actions.filter(|a| !a.is_empty()) {
                let skip = actions.len().saturating_sub(MAX_ACTIONS);
                if skip > 0 {
                    let text = format!("{skip} earlier actions");
                    rows.extend(draw::wrap(&[(&text, p.dim())], &gutter, &gutter, width));
                }
                rows.extend(self.actions(&actions[skip..], &gutter, width));
                if !e.text.is_empty() {
                    rows.push(Line::from(gutter.to_vec()));
                }
            }
            if e.failed.as_deref() == Some("cancelled") {
                rows.extend(draw::wrap(
                    &[("Stopped by you.", p.dim())],
                    &gutter,
                    &gutter,
                    width,
                ));
            } else if e.failed.is_some() && !e.text.is_empty() {
                for l in e.text.trim().lines() {
                    let lines = draw::wrap(&[(l, p.alarm())], &gutter, &gutter, width);
                    rows.extend(draw::fill(lines, width));
                }
            } else if !e.text.is_empty() {
                rows.extend(draw::markdown(&e.text, p, &gutter, width));
            }
            let mut end = Vec::new();
            if e.text.is_empty() {
                end.push(match &e.failed {
                    Some(state) => format!("Ended without an answer: {state}"),
                    None => "Ended without an answer".to_owned(),
                });
            }
            if let Some(t) = e.turn.as_ref().and_then(|t| self.seen_running.remove(t)) {
                end.push(duration(t.elapsed()));
            }
            if let Some(usage) = e.label.strip_prefix("usage: ").filter(|_| ui.work_mode) {
                end.push(if usage == "unknown" {
                    "tokens and cost unknown".to_owned()
                } else {
                    activity::usage(usage)
                });
                if usage != "unknown" {
                    end.push("cost unknown".to_owned());
                }
            }
            if !end.is_empty() || on_thread {
                let tail = if on_thread { p.thread_end() } else { "  " };
                rows.extend(draw::wrap(
                    &[(&end.join(p.dot()), p.dim())],
                    &[Span::styled(
                        tail,
                        if on_thread { p.accent() } else { p.dim() },
                    )],
                    &[Span::raw("  ")],
                    width,
                ));
            }
            rows.push(Line::default());
        }
    }

    /// `Ran cargo check`: the verb stands out, a failure is red.
    /// Actions as a small table, one row each.
    fn actions(&self, lines: &[String], gutter: &[Span<'static>], width: usize) -> Vec<Row> {
        let p = self.paint;
        activity::tidy(lines)
            .into_iter()
            .map(|a| {
                let mut row = gutter.to_vec();
                row.push(Span::styled(format!("{:<8}", a.verb), p.dim()));
                let tail = if a.problem.is_empty() {
                    String::new()
                } else {
                    format!("  {}", a.problem)
                };
                let room = width.saturating_sub(draw::width_of(&row) + tail.len() + 1);
                row.push(Span::raw(draw::shorten(&a.text, room)));
                row.push(Span::styled(tail, p.error()));
                Line::from(row)
            })
            .collect()
    }

    fn live(&mut self, ui: &mut AppState, width: usize, height: usize) -> Live {
        let mut lines: Vec<Row> = Vec::new();
        if self.page != Page::FirstLook {
            self.working(ui, width, height, &mut lines);
        }
        self.hits = vec![None; lines.len()];
        self.footer_line = None;
        let mut cursor = None;
        self.preview_look();
        let p = self.paint;
        if let Some(t) = self.busy.filter(|t| t.elapsed() >= SLOW) {
            lines.push(Line::from(vec![
                Span::styled(p.bullet(), p.accent()),
                Span::styled(
                    format!("{} {}", self.wait.doing(), duration(t.elapsed())),
                    p.dim(),
                ),
            ]));
            lines.push(Line::default());
            self.hits.resize(lines.len(), None);
        }
        if let Some(menu) = self.menu(ui) {
            let popup = self.page == Page::Chat && !self.request_open(ui);
            if popup {
                cursor = self.composer(ui, width, &mut lines);
            }
            for (text, style) in &menu.title {
                lines.extend(draw::fill(draw::plain(text, *style, "  ", width), width));
            }
            if !menu.title.is_empty() {
                lines.push(Line::default());
            }
            if !menu.sample.is_empty() {
                lines.extend(menu.sample);
                lines.push(Line::default());
            }
            self.hits.resize(lines.len(), None);
            self.selected = self.selected.min(menu.items.len().saturating_sub(1));
            let room = height.saturating_sub(lines.len() + 4).clamp(3, 10);
            let first = (self.selected + 1).saturating_sub(room);
            let column = menu
                .items
                .iter()
                .map(|i| unicode_width::UnicodeWidthStr::width(i.label.as_str()))
                .max()
                .unwrap_or(0)
                .min(width / 2);
            for (n, item) in menu.items.iter().enumerate().skip(first).take(room) {
                let on = n == self.selected;
                let style = if on {
                    p.bold().patch(p.accent())
                } else {
                    Default::default()
                };
                let pad = column
                    .saturating_sub(unicode_width::UnicodeWidthStr::width(item.label.as_str()));
                let row = Line::from(vec![
                    Span::styled(if on { p.prompt() } else { "  " }, style),
                    Span::styled(item.label.clone(), style),
                    Span::styled(format!("{}  {}", " ".repeat(pad), item.hint), p.dim()),
                ]);
                lines.push(row);
                self.hits.push(Some(n));
            }
            lines.push(Line::default());
            if !self.note.is_empty() {
                lines.extend(draw::plain(&self.note, p.warn(), "  ", width));
            }
            let foot = if menu.items.len() > room {
                format!(
                    "{}{}{} of {}",
                    menu.foot,
                    p.dot(),
                    self.selected + 1,
                    menu.items.len()
                )
            } else {
                menu.foot.to_owned()
            };
            lines.extend(draw::plain(&foot, p.dim(), "  ", width));
            if self.request_open(ui) && !self.armed {
                lines.push(Line::default());
                cursor = self.composer(ui, width, &mut lines);
            }
        } else if self.page.has_text() {
            let (title, help) = self.page.text_title();
            lines.push(Line::styled(format!("  {title}"), p.bold()));
            lines.push(Line::default());
            cursor = editor(&self.text, "", p, width, &mut lines);
            lines.push(Line::default());
            if !self.note.is_empty() {
                lines.extend(draw::plain(&self.note, p.warn(), "  ", width));
            }
            lines.extend(draw::plain(help, p.dim(), "  ", width));
        } else {
            cursor = self.composer(ui, width, &mut lines);
        }
        self.hits.resize(lines.len(), None);
        let lines = lines.into_iter().map(|l| cut(l, width)).collect();
        Live { lines, cursor }
    }

    /// Agents that are working now, with their last actions and the end of the text.
    fn working(&self, ui: &AppState, width: usize, height: usize, lines: &mut Vec<Row>) {
        let p = self.paint;
        let busy: Vec<_> = ui
            .sessions
            .iter()
            .filter(|s| ui.work_mode && s.status == SessionStatus::Working)
            .collect();
        let room = (height / 2 / busy.len().max(1)).clamp(1, 12);
        for s in busy {
            let turn = ui
                .turns
                .iter()
                .find(|(_, t)| t.session_id == s.id && t.state == "may_have_been_sent")
                .map(|(id, _)| id);
            let since = turn.and_then(|t| self.seen_running.get(t));
            let waiting = ui
                .session_meta
                .get(&s.id)
                .is_some_and(|m| m.waiting_approval);
            let state = if waiting {
                "waits for your answer".to_owned()
            } else {
                match since {
                    Some(t) => format!("working {}", duration(t.elapsed())),
                    None => "working".to_owned(),
                }
            };
            lines.push(Line::from(vec![
                Span::styled(p.bullet(), if waiting { p.warn() } else { p.accent() }),
                Span::styled(handle(ui, &s.id), p.bold()),
                Span::styled(
                    format!(" {state}"),
                    if waiting { p.warn() } else { p.dim() },
                ),
            ]));
            let gutter = [Span::raw("  ")];
            let trouble = ui
                .session_meta
                .get(&s.id)
                .and_then(|m| m.temporary_error.as_deref());
            if let Some(text) = trouble {
                lines.extend(draw::plain(text, p.warn(), "  ", width));
            }
            let mut body = Vec::new();
            if let Some(turn) = turn {
                if let Some(lines) = ui.activity.get(turn) {
                    body.extend(self.actions(lines, &gutter, width));
                }
                let id = format!("{turn}:a");
                let text = ui
                    .chats
                    .get(&s.id)
                    .and_then(|l| l.iter().find(|e| e.id == id));
                if let Some(e) = text {
                    body.extend(draw::markdown(&e.text, p, &gutter, width));
                }
            }
            let skip = body.len().saturating_sub(room);
            lines.extend(body.into_iter().skip(skip));
            lines.push(Line::default());
        }
    }

    fn composer(
        &mut self,
        ui: &mut AppState,
        width: usize,
        lines: &mut Vec<Row>,
    ) -> Option<(usize, u16)> {
        let p = self.paint;
        let who = handle(ui, &ui.selected_chat);
        let known = ui.sessions.iter().any(|s| s.id == ui.selected_chat);
        let hint = if known {
            format!("Message {who}")
        } else {
            "Type /new to add an agent".to_owned()
        };
        let cursor = editor(draft(ui), &hint, p, width, lines);
        lines.push(Line::default());
        let mut parts = Vec::new();
        if known {
            let target = ui
                .drafts
                .get(&ui.selected_chat)
                .map_or("", |d| d.text.as_str())
                .trim_start()
                .split_once(char::is_whitespace)
                .and_then(|(name, _)| name.strip_prefix('@'))
                .and_then(|name| find_agent(ui, name.trim_end_matches([',', ':'])))
                .unwrap_or_else(|| ui.selected_chat.clone());
            let recipient = handle(ui, &target);
            parts.push(format!("to {recipient}"));
            if ui.work_mode {
                let details = self.agent_details(ui, &target, true).join(p.dot());
                let room = width.saturating_sub(recipient.len() + 42);
                if !details.is_empty() && room > 8 {
                    parts.push(draw::shorten(&details, room));
                }
            }
        }
        let waiting = ui.approval_view.items.len();
        if waiting > 0 {
            parts.push(format!("{waiting} permission request(s): /approvals"));
        }
        if ui
            .session_meta
            .get(&ui.selected_chat)
            .is_some_and(|m| m.queue_paused)
        {
            parts.push("queue paused: /resume".to_owned());
        }
        if ui
            .sessions
            .iter()
            .any(|s| s.status == SessionStatus::Working)
            && ui.work_mode
        {
            parts.push("esc stop".to_owned());
        }
        parts.push("/ commands".to_owned());
        if ui.sessions.len() > 1 {
            parts.push("@ agents".to_owned());
        }
        for (text, style) in [
            (ui.storage_error.clone().unwrap_or_default(), p.alarm()),
            (self.note.clone(), p.warn()),
            (ui.status_hint.clone(), p.warn()),
        ] {
            if !text.is_empty() {
                lines.extend(draw::fill(draw::plain(&text, style, "  ", width), width));
            }
        }
        if self.menu(ui).is_some() {
            return cursor;
        }
        self.footer_line = Some(lines.len());
        lines.push(Line::styled(format!("  {}", parts.join(p.dot())), p.dim()));
        cursor
    }

    /// Last lines after the interface closes.
    pub fn farewell(&self, ui: &AppState) -> Vec<Row> {
        let p = self.paint;
        let busy: Vec<String> = ui
            .sessions
            .iter()
            .filter(|s| s.status == SessionStatus::Working)
            .map(|s| handle(ui, &s.id))
            .collect();
        if ui.demo_mode || !self.keep_daemon {
            return Vec::new();
        }
        let text = if ui.daemon_stopped {
            "The background daemon stopped. Run batonloom to start again.".to_owned()
        } else if ui.team_running {
            "The team pauses after the current turn. To go on, run batonloom and type /start."
                .to_owned()
        } else if busy.is_empty() {
            "Run batonloom to come back. To stop the background daemon, use /shutdown there."
                .to_owned()
        } else {
            format!(
                "Still working: {}. Run batonloom to come back.",
                busy.join(", ")
            )
        };
        vec![Line::styled(text, p.dim())]
    }
}

struct Piece {
    at: (u64, usize, bool),
    id: String,
    turn: Option<String>,
    session: SessionId,
    mine: bool,
    text: String,
    label: String,
    failed: Option<String>,
}

/// Complete only the final token, preserving the leader and the rest of the message.
fn inline_mention(ui: &AppState) -> Option<&str> {
    let d = ui.drafts.get(&ui.selected_chat)?;
    if !ui.work_mode || d.cursor_byte != d.text.len() {
        return None;
    }
    let (_, word) = d.text.rsplit_once(char::is_whitespace)?;
    word.strip_prefix('@')
}

fn clear_completion(ui: &mut AppState) {
    if let Some(name) = inline_mention(ui) {
        let len = name.len() + 1;
        let d = draft(ui);
        d.cursor_byte -= len;
        d.text.truncate(d.cursor_byte);
    } else {
        draft(ui).take();
    }
}

fn draft(ui: &mut AppState) -> &mut DraftBuffer {
    ui.drafts.entry(ui.selected_chat.clone()).or_default()
}

fn newline(key: KeyEvent) -> bool {
    key.modifiers
        .intersects(KeyModifiers::ALT | KeyModifiers::SHIFT)
}

fn edit(d: &mut DraftBuffer, key: KeyEvent, multiline: bool) {
    let ctrl = key.modifiers.contains(KeyModifiers::CONTROL);
    let alt = key.modifiers.contains(KeyModifiers::ALT);
    match key.code {
        KeyCode::Enter if multiline => d.push_char('\n'),
        KeyCode::Char('j') if ctrl && multiline => d.push_char('\n'),
        KeyCode::Char('u') if ctrl => {
            d.take();
        }
        KeyCode::Char('w') if ctrl => {
            while d.text[..d.cursor_byte].ends_with(' ') {
                d.backspace();
            }
            while d.cursor_byte > 0 && !d.text[..d.cursor_byte].ends_with([' ', '\n']) {
                d.backspace();
            }
        }
        KeyCode::Char('a') if ctrl => home(d),
        KeyCode::Char('e') if ctrl => end(d),
        KeyCode::Home => home(d),
        KeyCode::End => end(d),
        KeyCode::Backspace => d.backspace(),
        KeyCode::Delete => d.delete(),
        KeyCode::Left => d.move_left(),
        KeyCode::Right => d.move_right(),
        KeyCode::Up | KeyCode::Down => vertical(d, key.code == KeyCode::Up),
        // AltGr arrives as Ctrl+Alt on Windows and types ordinary characters.
        KeyCode::Char(c) if ctrl == alt => d.push_char(c),
        _ => {}
    }
}

fn home(d: &mut DraftBuffer) {
    d.cursor_byte = d.text[..d.cursor_byte].rfind('\n').map_or(0, |i| i + 1);
}

fn end(d: &mut DraftBuffer) {
    d.cursor_byte = d.text[d.cursor_byte..]
        .find('\n')
        .map_or(d.text.len(), |i| d.cursor_byte + i);
}

fn vertical(d: &mut DraftBuffer, up: bool) {
    let start = d.text[..d.cursor_byte].rfind('\n').map_or(0, |i| i + 1);
    let column = d.text[start..d.cursor_byte].chars().count();
    let line = if up {
        if start == 0 {
            d.cursor_byte = 0;
            return;
        }
        d.text[..start - 1].rfind('\n').map_or(0, |i| i + 1)
    } else {
        end(d);
        if d.cursor_byte == d.text.len() {
            return;
        }
        d.cursor_byte + 1
    };
    let rest = &d.text[line..];
    let stop = rest.find('\n').unwrap_or(rest.len());
    d.cursor_byte = line
        + rest[..stop]
            .char_indices()
            .nth(column)
            .map_or(stop, |(i, _)| i);
}

/// Draws the input box and returns the place of the cursor.
fn editor(
    d: &DraftBuffer,
    hint: &str,
    p: Paint,
    width: usize,
    lines: &mut Vec<Row>,
) -> Option<(usize, u16)> {
    use unicode_width::UnicodeWidthChar;
    const ROWS: usize = 8;
    let bg = p.mine();
    let width = width.saturating_sub(1);
    let room = width.saturating_sub(3).max(2);
    let mut rows = vec![String::new()];
    let (mut used, mut at) = (0, (0, 0));
    for (i, c) in d.text.char_indices() {
        let w = c.width().unwrap_or(0);
        if c != '\n' && used + w > room {
            rows.push(String::new());
            used = 0;
        }
        if i == d.cursor_byte {
            at = (rows.len() - 1, used);
        }
        if c == '\n' {
            rows.push(String::new());
            used = 0;
        } else if w > 0 {
            rows.last_mut().expect("row").push(c);
            used += w;
        }
    }
    if d.cursor_byte == d.text.len() {
        at = (rows.len() - 1, used);
    }
    let first = (at.0 + 1).saturating_sub(ROWS);
    let base = lines.len();
    for (n, text) in rows.into_iter().enumerate().skip(first).take(ROWS) {
        let head = if n == 0 { p.prompt() } else { "  " };
        let mut row = Line::from(vec![
            Span::styled(head, bg.patch(p.accent()).patch(p.bold())),
            Span::styled(text, bg),
        ]);
        if d.text.is_empty() {
            row.spans
                .push(Span::styled(hint.to_owned(), bg.patch(p.dim())));
        }
        if bg.bg.is_some() {
            let pad = width.saturating_sub(row.width());
            row.spans.push(Span::styled(" ".repeat(pad), bg));
        }
        lines.push(row);
    }
    Some((base + at.0 - first, 2 + at.1 as u16))
}

fn duration(d: Duration) -> String {
    let s = d.as_secs();
    match s {
        0..60 => format!("{s}s"),
        60..3600 => format!("{}m {:02}s", s / 60, s % 60),
        _ => format!("{}h {:02}m", s / 3600, s / 60 % 60),
    }
}

fn styled_parts(row: &Row) -> Vec<(&str, ratatui::style::Style)> {
    row.spans
        .iter()
        .map(|s| (s.content.as_ref(), row.style.patch(s.style)))
        .collect()
}

fn refit(row: Row, width: usize) -> Vec<Row> {
    if row.width() <= width {
        return vec![row];
    }
    draw::wrap(&styled_parts(&row), &[], &[Span::raw("  ")], width)
}

fn cut(row: Row, width: usize) -> Row {
    if row.width() <= width {
        return row;
    }
    draw::wrap(&styled_parts(&row), &[], &[], width).swap_remove(0)
}

pub fn stopped(ui: &AppState, id: &SessionId) -> bool {
    ui.session_meta.get(id).is_some_and(|m| m.stopped)
}

/// Short unique names for `@`: `codex`, `agy`, `codex-2`. Messages are routed by session ID.
/// A name that was shown once stays with its ID, see `pin_names`.
pub fn handles(ui: &AppState) -> Vec<(SessionId, String)> {
    let mut used: BTreeSet<String> = ui.names.values().cloned().collect();
    ui.sessions
        .iter()
        .map(|s| {
            if let Some(name) = ui.names.get(&s.id) {
                return (s.id.clone(), name.clone());
            }
            let base = match s.client_kind.as_str() {
                crate::adapters::ANTIGRAVITY_ADAPTER_ID => "agy".to_owned(),
                kind if ui.demo_mode || kind.is_empty() || kind == crate::demo::ADAPTER_ID => {
                    first_word(&s.display_name)
                }
                other => first_word(other),
            };
            let mut name = base.clone();
            let mut n = 1;
            while !used.insert(name.clone()) {
                n += 1;
                name = format!("{base}-{n}");
            }
            (s.id.clone(), name)
        })
        .collect()
}

pub fn pin_names(ui: &mut AppState) {
    let names = handles(ui);
    ui.names.extend(names);
}

/// Explicit addresses take precedence over incidental CLI names. Ignore email addresses.
fn explicit_agents(text: &str) -> Vec<&str> {
    text.match_indices('@')
        .filter_map(|(at, _)| {
            if at != 0 && !text[..at].ends_with(char::is_whitespace) {
                return None;
            }
            let name = text[at + 1..]
                .split(|c: char| !(c.is_alphanumeric() || matches!(c, '-' | '_' | '.')))
                .next()?
                .trim_end_matches('.');
            (!name.is_empty() && !name.contains('.')).then_some(name)
        })
        .collect()
}

/// Other agents that a message names.
fn named_agents(ui: &AppState, target: &SessionId, text: &str) -> Vec<SessionId> {
    let words = words(text);
    handles(ui)
        .into_iter()
        .filter(|(id, name)| id != target && !stopped(ui, id) && words.contains(name))
        .map(|(id, _)| id)
        .collect()
}

fn words(text: &str) -> BTreeSet<String> {
    text.to_lowercase()
        .split(|c: char| !(c.is_alphanumeric() || matches!(c, '-' | '_')))
        .map(str::to_owned)
        .collect()
}

/// An agent outside a team does not know the others. Asked to give work to `agy`, it looks for
/// a program with that name.
fn other_agent_hint(ui: &AppState, target: &SessionId, text: &str) -> Option<String> {
    let me = handle(ui, target);
    if let Some(other) = named_agents(ui, target, text).first() {
        let other = handle(ui, other);
        return Some(format!(
            "{me} does not see {other} here. To give {other} work, start a message with @{other}."
        ));
    }
    let words = words(text);
    let missing = ["agy", "codex"]
        .into_iter()
        .find(|n| words.contains(*n) && !me.starts_with(n))?;
    Some(format!(
        "{me} does not see other agents here. Add {missing} with /new, then ask again."
    ))
}

fn first_word(text: &str) -> String {
    let word: String = text
        .trim()
        .chars()
        .take_while(|c| c.is_alphanumeric() || matches!(c, '-' | '_' | '.'))
        .take(24)
        .collect();
    if word.is_empty() {
        "agent".to_owned()
    } else {
        word.to_lowercase()
    }
}

pub fn handle(ui: &AppState, id: &SessionId) -> String {
    handles(ui)
        .into_iter()
        .find(|(i, _)| i == id)
        .map_or_else(|| "no agent".to_owned(), |(_, n)| n)
}

fn find_agent(ui: &AppState, name: &str) -> Option<SessionId> {
    let lower = name.to_lowercase();
    handles(ui)
        .into_iter()
        .find(|(id, n)| (*n == lower || id.as_str() == name) && !stopped(ui, id))
        .map(|(id, _)| id)
}

/// Makes the agent the receiver. An unsent text moves along.
fn select(ui: &mut AppState, id: &SessionId) {
    if ui.selected_chat == *id {
        return;
    }
    let text = draft(ui).take();
    ui.selected_chat = id.clone();
    if !text.is_empty() {
        draft(ui).push_str(&text);
    }
}

fn next_agent(ui: &mut AppState) {
    let ids: Vec<SessionId> = ui
        .sessions
        .iter()
        .map(|s| s.id.clone())
        .filter(|id| !stopped(ui, id))
        .collect();
    if ids.is_empty() {
        return;
    }
    let at = ids.iter().position(|id| *id == ui.selected_chat);
    let next = at.map_or(0, |i| (i + 1) % ids.len());
    select(ui, &ids[next].clone());
}

/// Runs the chat in the current terminal until the operator leaves.
pub fn run(
    ui: &mut AppState,
    chat: &mut Chat,
    mut on_step: impl FnMut(&mut AppState, Option<UiAction>) -> Step,
) -> Result<()> {
    let (cols, rows) = crossterm::terminal::size()?;
    let mut guard = TerminalGuard::enter()?;
    let mut screen = InlineScreen::start(std::io::stdout(), cols, rows)?;
    ui.dirty = true;
    let mut seen = (screen.size(), Instant::now());
    while !ui.should_quit {
        // Classic Windows consoles report the size of their buffer in resize events, or nothing
        // when only the height changes, so the window itself is asked.
        let window = crossterm::terminal::size()?;
        if window != seen.0 {
            seen = (window, Instant::now());
        }
        let settled = window == screen.size();
        if !settled && seen.1.elapsed() >= RESIZE_PAUSE {
            screen.resize(window.0, window.1)?;
            ui.dirty = true;
            continue;
        }
        if !settled {
            // Drawing while the window still changes would leave copies behind.
        } else if chat.tick(ui) || std::mem::take(&mut ui.dirty) {
            ui.dirty = false;
            let (cols, rows) = screen.size();
            let (done, live) = chat.view(ui, cols, rows);
            screen.update(&done, live)?;
            guard.set_mouse(chat.wants_mouse(ui))?;
        }
        let mut action = None;
        if poll(Duration::from_millis(50))? {
            let next = match read()? {
                Event::Resize(..) => UiAction::None,
                Event::Mouse(m) => chat.mouse(ui, m.kind, screen.live_line_at(m.row)),
                event => chat.event(ui, &event),
            };
            action = (next != UiAction::None).then_some(next);
        }
        let step = on_step(ui, action);
        if step.finished {
            chat.after(ui);
        }
        chat.set_busy(step.busy);
    }
    screen.finish(&chat.farewell(ui))?;
    Ok(())
}
