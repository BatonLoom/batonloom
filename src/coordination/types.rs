use batonloom_core::{
    AttemptId, CoreError, ErrorCode, EventId, OfferId, ProjectId, RequestId, ReviewVerdict, RunId,
    ServerTime, SessionId, SnapshotId, SnapshotRefKind, TaskId, TaskState,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeSet;
use std::fmt;

pub const MAX_CONNECTIONS: usize = 64;
pub const MAX_INFLIGHT_PER_BRIDGE: usize = 8;
pub const MAX_WRITER_QUEUE: usize = 64;
pub const MAX_REPLIES_PER_CONN: usize = 32;
pub const MAX_WIRE_FRAME_BYTES: usize = 256 * 1024;
pub const MAX_TASK_PACKET_BYTES: usize = 4 * 1024;
pub const MAX_CHECKPOINT_BYTES: usize = 4 * 1024;
pub const MAX_SUBMIT_RESULT_BYTES: usize = 2 * 1024;
pub const MAX_REVIEW_NOTES_BYTES: usize = 2 * 1024;
pub const MAX_EVENT_SUMMARY_BYTES: usize = 512;
pub const MAX_OUTSTANDING_INTENTS_PER_RECIPIENT: usize = 256;
pub const MAX_UNACKED_DELIVERIES_PER_RECIPIENT: usize = 256;
pub const TERMINAL_DELIVERY_RESERVE: usize = 32;
pub const MAX_WAIT_TIMEOUT_MS: u64 = 20_000;
pub const DEFAULT_OFFER_TTL_MS: u64 = 45_000;
pub const DEFAULT_LEASE_TTL_MS: u64 = 60_000;
pub const DEFAULT_HEARTBEAT_INTERVAL_MS: u64 = 15_000;

fn default_one() -> u64 {
    1
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ParticipantRole {
    Leader,
    Worker,
}

impl ParticipantRole {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Leader => "leader",
            Self::Worker => "worker",
        }
    }
}

/// Authenticated server-side caller identity bound at IPC join time.
/// Never constructed from MCP metadata or task payloads in production.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CallerContext {
    pub project_id: ProjectId,
    pub run_id: RunId,
    pub session_id: SessionId,
    pub instance_id: String,
    pub generation: u64,
    pub role: ParticipantRole,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunMembership {
    pub project_id: ProjectId,
    pub run_id: RunId,
    pub session_id: SessionId,
    pub alias: String,
    pub role: ParticipantRole,
    pub allowed_targets: BTreeSet<SessionId>,
    pub policy_version: u64,
    pub active_instance_id: Option<String>,
    pub active_generation: u64,
    pub last_contact_utc_ms: Option<i64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IntentState {
    Pending,
    Offered,
    Claimed,
    Declined,
    Expired,
    Cancelled,
    PausedForOperator,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PinnedIntent {
    pub intent_id: String,
    pub project_id: ProjectId,
    pub run_id: RunId,
    pub task_id: TaskId,
    pub target_session_id: SessionId,
    pub expected_revision: u64,
    pub leader_epoch: u64,
    pub state: IntentState,
    pub offer_id: Option<OfferId>,
    pub reason: Option<String>,
    #[serde(default)]
    pub enqueue_seq: u64,
    /// What the operator passed on together with the task. Only set by a handoff.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub handoff: Option<Value>,
    pub created_at_utc_ms: i64,
    pub updated_at_utc_ms: i64,
}

/// A task that the operator moves from one participant to another, or to a new turn.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HandoffRequest {
    pub project_id: ProjectId,
    pub run_id: RunId,
    pub task_id: TaskId,
    /// Must still be the latest attempt of the task.
    pub attempt_id: AttemptId,
    pub target: SessionId,
}

impl PinnedIntent {
    /// Durable per-recipient FIFO key independent of UTC clock jumps.
    pub fn order_key(&self) -> (u64, &str) {
        let seq = if self.enqueue_seq > 0 {
            self.enqueue_seq
        } else {
            self.intent_id
                .rsplit('-')
                .next()
                .and_then(|s| s.parse::<u64>().ok())
                .unwrap_or(0)
        };
        (seq, self.intent_id.as_str())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeliveryState {
    Pending,
    Delivered,
    Acked,
    Retired,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeliveryEventKind {
    TaskOffer,
    TaskClaimed,
    OfferDeclined,
    OfferExpired,
    TaskCancelled,
    LeaseRecovered,
    TaskSubmitted,
    TaskAccepted,
    TaskRejected,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DirectedDelivery {
    pub project_id: ProjectId,
    pub run_id: RunId,
    pub recipient_session_id: SessionId,
    pub delivery_seq: u64,
    pub event_id: EventId,
    pub source_journal_seq: Option<u64>,
    pub kind: DeliveryEventKind,
    pub task_id: TaskId,
    pub revision: u64,
    pub offer_id: Option<OfferId>,
    pub offer_expires_at_mono_ms: Option<u64>,
    pub offer_expires_at_utc_ms: Option<i64>,
    pub attempt_id: Option<AttemptId>,
    pub epoch: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checkpoint_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub submission_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot_id: Option<SnapshotId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verdict: Option<ReviewVerdict>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub files_captured: Option<bool>,
    pub summary: String,
    pub state: DeliveryState,
    pub issued_instance_id: Option<String>,
    pub issued_generation: Option<u64>,
    pub created_at_utc_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamFrontier {
    pub project_id: ProjectId,
    pub run_id: RunId,
    pub recipient_session_id: SessionId,
    pub next_seq: u64,
    pub acked_through: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MutationReceipt {
    pub namespace: String,
    pub project_id: ProjectId,
    pub run_id: RunId,
    pub sender_id: String,
    pub request_id: RequestId,
    pub payload_digest: String,
    pub response_json: Value,
    pub recorded_at_utc_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CoordinationMeta {
    pub next_run_num: u64,
    pub next_session_num: u64,
    pub next_task_num: u64,
    pub next_intent_num: u64,
    pub next_offer_num: u64,
    pub next_attempt_num: u64,
    pub next_event_num: u64,
    pub next_instance_num: u64,
    pub daemon_generation: u64,
    #[serde(default = "default_one")]
    pub next_checkpoint_num: u64,
    #[serde(default = "default_one")]
    pub next_snapshot_num: u64,
    #[serde(default = "default_one")]
    pub next_submission_num: u64,
}

impl Default for CoordinationMeta {
    fn default() -> Self {
        Self {
            next_run_num: 1,
            next_session_num: 1,
            next_task_num: 1,
            next_intent_num: 1,
            next_offer_num: 1,
            next_attempt_num: 1,
            next_event_num: 1,
            next_instance_num: 1,
            daemon_generation: 0,
            next_checkpoint_num: 1,
            next_snapshot_num: 1,
            next_submission_num: 1,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AttemptBinding {
    pub attempt_id: AttemptId,
    pub project_id: ProjectId,
    pub run_id: RunId,
    pub task_id: TaskId,
    pub session_id: SessionId,
    pub instance_id: String,
    pub generation: u64,
    pub epoch: u64,
    pub created_at_utc_ms: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CheckStatus {
    Passed,
    Failed,
    NotRun,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CheckpointCheckInput {
    pub name: String,
    pub status: CheckStatus,
    pub note: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CheckpointCheckRecord {
    pub name: String,
    pub status: CheckStatus,
    pub note: String,
    pub self_reported: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CheckpointInput {
    pub summary: String,
    #[serde(default)]
    pub done: Vec<String>,
    #[serde(default)]
    pub pending: Vec<String>,
    #[serde(default)]
    pub decisions: Vec<String>,
    #[serde(default)]
    pub next: String,
    #[serde(default)]
    pub checks: Vec<CheckpointCheckInput>,
    #[serde(default)]
    pub risks: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskCheckpointRecord {
    pub checkpoint_id: String,
    pub snapshot_id: SnapshotId,
    pub snapshot_kind: SnapshotRefKind,
    pub files_captured: bool,
    pub project_id: ProjectId,
    pub run_id: RunId,
    pub task_id: TaskId,
    pub attempt_id: AttemptId,
    pub session_id: SessionId,
    pub epoch: u64,
    pub seq: u64,
    pub summary: String,
    pub done: Vec<String>,
    pub pending: Vec<String>,
    pub decisions: Vec<String>,
    pub next: String,
    pub checks: Vec<CheckpointCheckRecord>,
    pub risks: Vec<String>,
    pub created_at_utc_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskSubmissionRecord {
    pub submission_id: String,
    pub project_id: ProjectId,
    pub run_id: RunId,
    pub task_id: TaskId,
    pub attempt_id: AttemptId,
    pub session_id: SessionId,
    pub epoch: u64,
    pub checkpoint_id: String,
    pub snapshot_id: SnapshotId,
    pub snapshot_kind: SnapshotRefKind,
    pub files_captured: bool,
    pub result_text: String,
    pub verdict: Option<ReviewVerdict>,
    pub review_notes: Option<String>,
    pub reviewed_at_utc_ms: Option<i64>,
    pub created_at_utc_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskPacket {
    pub goal: String,
    pub acceptance: Vec<String>,
    pub scope: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum WaitResult {
    Event {
        event_id: EventId,
        delivery_seq: u64,
        event_type: DeliveryEventKind,
        task_id: TaskId,
        revision: u64,
        #[serde(skip_serializing_if = "Option::is_none")]
        offer_id: Option<OfferId>,
        #[serde(skip_serializing_if = "Option::is_none")]
        remaining_ttl_ms: Option<u64>,
        #[serde(skip_serializing_if = "Option::is_none")]
        attempt_id: Option<AttemptId>,
        #[serde(skip_serializing_if = "Option::is_none")]
        epoch: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        checkpoint_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        submission_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        snapshot_id: Option<SnapshotId>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        verdict: Option<ReviewVerdict>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        files_captured: Option<bool>,
        summary: String,
        acked_through: u64,
    },
    OutstandingOffer {
        event_id: EventId,
        delivery_seq: u64,
        task_id: TaskId,
        revision: u64,
        offer_id: OfferId,
        remaining_ttl_ms: u64,
        acked_through: u64,
    },
    Timeout {
        acked_through: u64,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OperatorRunSpec {
    pub project_id: String,
    pub goal: String,
    pub participants: Vec<String>,
    pub leader: String,
    pub edges: Vec<(String, String)>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CreatedRunInfo {
    pub project_id: ProjectId,
    pub run_id: RunId,
    pub leader_session_id: SessionId,
    pub leader_epoch: u64,
    pub participants: Vec<(String, SessionId, ParticipantRole)>,
    pub replayed: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionStatusView {
    pub session_id: SessionId,
    pub alias: String,
    pub role: ParticipantRole,
    pub connected: bool,
    pub active_wait: bool,
    pub last_contact_utc_ms: Option<i64>,
    pub pending_intents: usize,
    pub undelivered_events: usize,
    pub owned_tasks: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunInspection {
    pub project_id: ProjectId,
    pub run_id: RunId,
    pub leader_session_id: Option<SessionId>,
    pub leader_epoch: u64,
    pub status: String,
    pub sessions: Vec<SessionStatusView>,
    pub pending_intents: usize,
    pub offered_intents: usize,
    pub paused_intents: usize,
    pub active_waits: usize,
    pub tasks: Vec<TaskSummaryView>,
    pub daemon_model_dispatches: usize,
    pub external_usage: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskSummaryView {
    pub task_id: TaskId,
    pub state: TaskState,
    pub revision: u64,
    pub epoch: u64,
    pub owner_session_id: Option<SessionId>,
    pub active_attempt_id: Option<AttemptId>,
    pub offer_id: Option<OfferId>,
    pub delivery_status: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum CoordErrorCode {
    PolicyDenied,
    NotFound,
    InvalidInput,
    IdReuse,
    VersionConflict,
    StaleOwner,
    OfferExpired,
    LeaseExpired,
    WaitInProgress,
    Backpressure,
    Conflict,
    NotReady,
    InvalidDependency,
    StorageUnavailable,
    ShuttingDown,
    Unauthorized,
    ResponseTooLarge,
    SnapshotMissing,
    AlreadyAccepted,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CoordError {
    pub code: CoordErrorCode,
    pub retryable: bool,
    pub message: String,
}

impl CoordError {
    pub fn new(code: CoordErrorCode, retryable: bool, message: impl Into<String>) -> Self {
        Self {
            code,
            retryable,
            message: message.into(),
        }
    }

    pub fn policy_denied(message: impl Into<String>) -> Self {
        Self::new(CoordErrorCode::PolicyDenied, false, message)
    }

    pub fn invalid_input(message: impl Into<String>) -> Self {
        Self::new(CoordErrorCode::InvalidInput, false, message)
    }

    pub fn not_found(message: impl Into<String>) -> Self {
        Self::new(CoordErrorCode::NotFound, false, message)
    }

    pub fn storage_unavailable(message: impl Into<String>) -> Self {
        Self::new(CoordErrorCode::StorageUnavailable, true, message)
    }

    pub fn response_too_large(message: impl Into<String>) -> Self {
        Self::new(CoordErrorCode::ResponseTooLarge, false, message)
    }
}

impl From<CoreError> for CoordError {
    fn from(err: CoreError) -> Self {
        let code = match err.code {
            ErrorCode::PolicyDenied => CoordErrorCode::PolicyDenied,
            ErrorCode::NotFound => CoordErrorCode::NotFound,
            ErrorCode::IdReuse => CoordErrorCode::IdReuse,
            ErrorCode::VersionConflict => CoordErrorCode::VersionConflict,
            ErrorCode::StaleOwner => CoordErrorCode::StaleOwner,
            ErrorCode::OfferExpired => CoordErrorCode::OfferExpired,
            ErrorCode::LeaseExpired => CoordErrorCode::LeaseExpired,
            ErrorCode::NotReady => CoordErrorCode::NotReady,
            ErrorCode::InvalidDependency => CoordErrorCode::InvalidDependency,
            ErrorCode::AlreadyAccepted => CoordErrorCode::AlreadyAccepted,
            ErrorCode::SnapshotMissing => CoordErrorCode::SnapshotMissing,
        };
        Self::new(code, err.retryable, err.message)
    }
}

impl fmt::Display for CoordError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:?}: {}", self.code, self.message)
    }
}

impl std::error::Error for CoordError {}

pub fn truncate_utf8(input: &str, max_bytes: usize) -> String {
    if input.len() <= max_bytes {
        return input.to_owned();
    }
    let mut end = max_bytes;
    while !input.is_char_boundary(end) {
        end -= 1;
    }
    input[..end].to_owned()
}

pub fn remaining_ttl_ms(expires_at_mono_ms: Option<u64>, now: ServerTime) -> u64 {
    expires_at_mono_ms
        .map(|exp| exp.saturating_sub(now.mono_ms))
        .unwrap_or(0)
}
