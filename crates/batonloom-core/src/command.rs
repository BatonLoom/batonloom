use crate::ids::{AttemptId, OfferId, ProjectId, RequestId, RunId, SessionId, SnapshotId, TaskId};
use crate::types::TaskState;
use serde::{Deserialize, Serialize};
use std::fmt;

/// Flow 2: Explicit task coordination command envelope.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommandEnvelope {
    pub project_id: ProjectId,
    pub run_id: RunId,
    pub sender: SessionId,
    pub request_id: RequestId,
    pub command: TaskCommand,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReviewVerdict {
    Approve,
    Reject,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum TaskCommand {
    CreateTask {
        task_id: TaskId,
        leader_epoch: u64,
        goal: String,
        acceptance: Vec<String>,
        scope: Vec<String>,
        dependencies: Vec<TaskId>,
    },
    AssignTask {
        task_id: TaskId,
        leader_epoch: u64,
        expected_revision: u64,
        target: SessionId,
        offer_id: OfferId,
        reason: Option<String>,
    },
    DeclineOffer {
        task_id: TaskId,
        offer_id: OfferId,
        expected_revision: u64,
        reason: Option<String>,
    },
    ClaimTask {
        task_id: TaskId,
        offer_id: OfferId,
        expected_revision: u64,
        attempt_id: AttemptId,
    },
    RenewLease {
        task_id: TaskId,
        attempt_id: AttemptId,
        epoch: u64,
    },
    SaveCheckpoint {
        task_id: TaskId,
        attempt_id: AttemptId,
        epoch: u64,
        expected_revision: u64,
        snapshot_id: SnapshotId,
        summary: String,
        #[serde(
            default,
            skip_serializing_if = "crate::types::SnapshotRefKind::is_synthetic"
        )]
        snapshot_kind: crate::types::SnapshotRefKind,
    },
    SubmitTask {
        task_id: TaskId,
        attempt_id: AttemptId,
        epoch: u64,
        expected_revision: u64,
        snapshot_id: SnapshotId,
    },
    ReviewTask {
        task_id: TaskId,
        leader_epoch: u64,
        expected_revision: u64,
        snapshot_id: SnapshotId,
        verdict: ReviewVerdict,
        notes: Option<String>,
    },
    CancelTask {
        task_id: TaskId,
        leader_epoch: u64,
        expected_revision: u64,
        reason: String,
    },
    SwitchLeader {
        expected_leader_epoch: u64,
        new_leader: Option<SessionId>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommandReceipt {
    pub task_id: Option<TaskId>,
    pub state: Option<TaskState>,
    pub revision: Option<u64>,
    pub epoch: Option<u64>,
    pub leader_epoch: u64,
    pub offer_id: Option<OfferId>,
    pub attempt_id: Option<AttemptId>,
    pub lease_expires_at_utc_ms: Option<i64>,
    pub replayed: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ErrorCode {
    StaleOwner,
    LeaseExpired,
    OfferExpired,
    VersionConflict,
    NotReady,
    PolicyDenied,
    SnapshotMissing,
    IdReuse,
    AlreadyAccepted,
    InvalidDependency,
    NotFound,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CoreError {
    pub code: ErrorCode,
    pub message: String,
    pub retryable: bool,
    pub current_state: Option<TaskState>,
    pub current_revision: Option<u64>,
    pub current_epoch: Option<u64>,
}

impl CoreError {
    pub fn simple(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            retryable: false,
            current_state: None,
            current_revision: None,
            current_epoch: None,
        }
    }

    pub fn with_task_context(
        code: ErrorCode,
        message: impl Into<String>,
        state: TaskState,
        revision: u64,
        epoch: u64,
    ) -> Self {
        Self {
            code,
            message: message.into(),
            retryable: false,
            current_state: Some(state),
            current_revision: Some(revision),
            current_epoch: Some(epoch),
        }
    }
}

impl fmt::Display for CoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:?}: {}", self.code, self.message)
    }
}

impl std::error::Error for CoreError {}
