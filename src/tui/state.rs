//! What the interface knows: sessions, messages, and answers of the daemon.

use batonloom_core::{SessionId, SessionInfo};
use std::collections::{BTreeMap, BTreeSet, VecDeque};

pub const MAX_MESSAGES_PER_SESSION: usize = 5000;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PersistState {
    Confirmed,
    Pending,
    Failed(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChatEntry {
    pub id: String,
    pub author: String,
    pub is_user: bool,
    pub text: String,
    pub timestamp_label: String,
    pub pending_id: Option<u64>,
    pub persist_state: PersistState,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DraftBuffer {
    pub text: String,
    pub cursor_byte: usize,
}

impl DraftBuffer {
    pub fn push_char(&mut self, c: char) {
        self.text.insert(self.cursor_byte, c);
        self.cursor_byte += c.len_utf8();
    }

    pub fn push_str(&mut self, s: &str) {
        self.text.insert_str(self.cursor_byte, s);
        self.cursor_byte += s.len();
    }

    pub fn backspace(&mut self) {
        if self.cursor_byte == 0 {
            return;
        }
        if let Some((prev_idx, _)) = self.text[..self.cursor_byte].char_indices().next_back() {
            self.text.remove(prev_idx);
            self.cursor_byte = prev_idx;
        }
    }

    pub fn delete(&mut self) {
        if self.cursor_byte < self.text.len() {
            self.text.remove(self.cursor_byte);
        }
    }

    pub fn move_left(&mut self) {
        if let Some((prev_idx, _)) = self.text[..self.cursor_byte].char_indices().next_back() {
            self.cursor_byte = prev_idx;
        }
    }

    pub fn move_right(&mut self) {
        if let Some(ch) = self.text[self.cursor_byte..].chars().next() {
            self.cursor_byte += ch.len_utf8();
        }
    }

    pub fn take(&mut self) -> String {
        self.cursor_byte = 0;
        std::mem::take(&mut self.text)
    }

    pub fn is_empty(&self) -> bool {
        self.text.trim().is_empty()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum DiffMode {
    #[default]
    BaseToLatest,
    SnapshotToSnapshot,
    LatestToUnverified,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DiffViewFile {
    pub path: String,
    pub old_path: Option<String>,
    pub status: String,
    pub added_lines: Option<u64>,
    pub deleted_lines: Option<u64>,
    pub binary: bool,
}

#[derive(Debug, Clone, Default)]
pub struct DiffViewState {
    pub session_id: String,
    pub mode: DiffMode,
    pub files: Vec<DiffViewFile>,
    pub patch: String,
    pub patch_loaded: bool,
    pub status_line: String,
    pub endpoint_line: String,
    pub total_files: usize,
    pub files_truncated: bool,
    pub diff_truncated: bool,
}

impl DiffViewState {
    pub fn reset_for_session(&mut self, session_id: String) {
        *self = Self {
            session_id,
            mode: DiffMode::BaseToLatest,
            status_line: "Loading diff metadata; no model request is made.".to_owned(),
            ..Self::default()
        };
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SessionDisplayMeta {
    pub requested_model: Option<String>,
    pub effort: Option<String>,
    pub confirmed_model: Option<String>,
    pub is_attached: bool,
    pub last_usage_summary: Option<String>,
    pub temporary_error: Option<String>,
    pub isolation_mode: Option<String>,
    pub project_dir: Option<String>,
    pub worktree_dir: Option<String>,
    pub project_id: String,
    pub team: Option<crate::tui::team_view::SessionTeam>,
    pub waiting_approval: bool,
    pub created: u64,
    pub stopped: bool,
    pub queue_paused: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TurnInfo {
    pub session_id: SessionId,
    pub state: String,
    pub created: u64,
}

impl TurnInfo {
    pub fn done(&self) -> bool {
        !matches!(
            self.state.as_str(),
            "queued" | "prepared" | "may_have_been_sent"
        )
    }
}

/// A CLI that can become an agent.
#[derive(Debug, Clone)]
pub struct AgentKind {
    pub adapter_id: String,
    pub label: String,
    pub program: Option<String>,
    /// Why it cannot be used now.
    pub missing: Option<String>,
    pub options: Vec<crate::adapters::OptionDescriptor>,
}

/// Choices for a new agent and the answers of the daemon about them.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct NewAgent {
    /// Session ID and expected profile for an in-place model change.
    pub editing: Option<(String, String, u64)>,
    /// Index in `agent_kinds`.
    pub kind: usize,
    pub folder: String,
    pub program: String,
    pub edit: bool,
    pub options: BTreeMap<String, String>,
    pub trust: Option<TrustPreview>,
    /// Set after the operator allowed the program.
    pub grant_id: String,
    /// What the CLI said about its models and sign-in.
    pub info: Option<crate::adapters::info::AgentInfo>,
    pub isolation: Option<GitIsolation>,
    pub error: String,
    pub session_id: String,
}

/// Exactly what a trust grant would allow.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TrustPreview {
    pub adapter_id: String,
    pub manifest_digest: String,
    pub executable_path: String,
    pub executable_sha256: String,
    pub working_dir: String,
    pub permission_scope: String,
}

/// Whether an agent can get its own Git copy of a folder.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GitIsolation {
    pub supported: bool,
    pub reason: String,
    pub has_uncommitted_changes: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Profile {
    pub profile_id: String,
    pub version: u64,
    pub adapter_id: String,
    pub options: BTreeMap<String, String>,
}

/// A member of a coordination run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Participant {
    pub project_id: String,
    pub run_id: String,
    pub session_id: String,
    pub alias: String,
    pub role: String,
}

#[derive(Clone)]
pub struct AppState {
    pub demo_mode: bool,
    pub work_mode: bool,
    pub active_turns_count: usize,
    pub sessions: Vec<SessionInfo>,
    pub session_meta: BTreeMap<SessionId, SessionDisplayMeta>,
    pub selected_chat: SessionId,
    pub drafts: BTreeMap<SessionId, DraftBuffer>,
    pub chats: BTreeMap<SessionId, VecDeque<ChatEntry>>,
    /// Actions reported by the CLI, by turn ID.
    pub activity: BTreeMap<String, Vec<String>>,
    pub turns: BTreeMap<String, TurnInfo>,
    /// Message IDs whose full text the chat needs.
    pub want_text: BTreeSet<String>,
    pub agent_kinds: Vec<AgentKind>,
    pub new_agent: NewAgent,
    pub profiles: Vec<Profile>,
    pub participants: Vec<Participant>,
    pub diff_view: DiffViewState,
    pub team_view: crate::tui::team_view::TeamViewState,
    pub run_view: crate::tui::run_view::RunViewState,
    pub approval_view: crate::tui::approval_view::ApprovalViewState,
    /// Names shown for agents, by session ID.
    pub names: BTreeMap<SessionId, String>,
    pub mouse_enabled: bool,
    pub unconfirmed_writes: usize,
    pub storage_error: Option<String>,
    pub status_hint: String,
    pub dirty: bool,
    pub should_quit: bool,
    pub daemon_stopped: bool,
    /// Short news of a team for the chat.
    pub notices: Vec<String>,
    /// A confirmed team goes on by itself.
    pub team_running: bool,
}

impl AppState {
    pub fn new(sessions: Vec<SessionInfo>, mouse_enabled: bool) -> Self {
        let first = sessions.first();
        Self {
            demo_mode: true,
            work_mode: false,
            active_turns_count: 0,
            selected_chat: first.map_or_else(|| SessionId::new("none"), |s| s.id.clone()),
            drafts: BTreeMap::new(),
            chats: sessions
                .iter()
                .map(|s| (s.id.clone(), VecDeque::new()))
                .collect(),
            sessions,
            session_meta: BTreeMap::new(),
            activity: BTreeMap::new(),
            turns: BTreeMap::new(),
            want_text: BTreeSet::new(),
            agent_kinds: Vec::new(),
            new_agent: NewAgent::default(),
            profiles: Vec::new(),
            participants: Vec::new(),
            diff_view: DiffViewState::default(),
            team_view: Default::default(),
            run_view: Default::default(),
            approval_view: Default::default(),
            names: BTreeMap::new(),
            mouse_enabled,
            unconfirmed_writes: 0,
            storage_error: None,
            status_hint: String::new(),
            dirty: true,
            should_quit: false,
            daemon_stopped: false,
            notices: Vec::new(),
            team_running: false,
        }
    }

    pub fn select_chat(&mut self, session_id: SessionId) {
        if self.sessions.iter().any(|s| s.id == session_id) {
            self.selected_chat = session_id;
            self.dirty = true;
        }
    }

    pub fn push_chat_message(&mut self, session_id: &SessionId, entry: ChatEntry) {
        let queue = self.chats.entry(session_id.clone()).or_default();
        if queue.len() >= MAX_MESSAGES_PER_SESSION {
            queue.pop_front();
        }
        queue.push_back(entry);
        self.dirty = true;
    }

    pub fn mark_chat_confirmed(&mut self, pending_id: u64) {
        for queue in self.chats.values_mut() {
            for entry in queue.iter_mut() {
                if entry.pending_id == Some(pending_id) {
                    entry.persist_state = PersistState::Confirmed;
                    self.dirty = true;
                    return;
                }
            }
        }
    }

    pub fn mark_chat_failed(&mut self, pending_id: u64, error: String) {
        for queue in self.chats.values_mut() {
            for entry in queue.iter_mut() {
                if entry.pending_id == Some(pending_id) {
                    entry.persist_state = PersistState::Failed(error);
                    self.dirty = true;
                    return;
                }
            }
        }
    }

    pub fn mark_chat_pending(&mut self, pending_id: u64) {
        for queue in self.chats.values_mut() {
            for entry in queue.iter_mut() {
                if entry.pending_id == Some(pending_id) {
                    entry.persist_state = PersistState::Pending;
                    self.dirty = true;
                    return;
                }
            }
        }
    }
}
