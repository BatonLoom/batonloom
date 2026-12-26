use batonloom_core::SessionId;

/// What the operator asked for. Only these reach the daemon or the demo.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UiAction {
    None,
    SendHumanMessage {
        target: SessionId,
        text: String,
    },
    CancelTurn {
        session_id: String,
        turn_id: String,
    },
    AnswerApproval {
        approval_id: String,
        session_id: String,
        turn_id: String,
        decision: &'static str,
    },
    ResumeQueue,
    RetryStorageWrites,
    LoadHistory,
    DiffRefresh,
    TeamRefresh,
    TeamJoin,
    TeamLeave,
    /// Send one message to every idle session of the run that has work.
    TeamStartWork,
    StartTeamRun,
    /// Hand the unfinished task to the selected participant and start its turn.
    TeamHandoff {
        unverified: Option<&'static str>,
    },
    IssueAttachInvite {
        participant: usize,
    },
    ImportManifest {
        path: String,
    },
    InspectNewAgent,
    /// Trust the program, then ask it for its models and sign-in state.
    AllowNewAgent,
    AddNewAgent,
    RemoveSession,
    ShutdownNow,
    Quit,
}
