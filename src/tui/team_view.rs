//! Team role and tasks of one session.

/// Participant the session acts as in a coordination run.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SessionTeam {
    pub run_id: String,
    pub participant_id: String,
    pub role: String,
    /// Goal and state of the task claimed in the most recent team turn.
    pub task: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TeamCandidate {
    pub run_id: String,
    pub participant_id: String,
    pub role: String,
    /// Managed session that acts as this participant: ID and name.
    pub session: Option<(String, String)>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum HandoffStep {
    #[default]
    Idle,
    /// The files contain changes made outside a turn; the operator decides about them.
    Unverified,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TeamViewState {
    pub session_id: String,
    pub candidates: Vec<TeamCandidate>,
    pub selected: usize,
    pub status_line: String,
    /// Newest task of this session that can be handed off: ID and description.
    pub unfinished: Option<(String, String)>,
    pub step: HandoffStep,
    /// What waits for the members of the run, for example `2 tasks to start`.
    pub waiting: String,
}
