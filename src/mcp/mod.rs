pub mod bridge;
pub mod protocol;

pub use bridge::run_mcp_bridge;
pub use protocol::{
    LEGACY_PROTOCOL_VERSION, MODERN_PROTOCOL_VERSION, McpAction, McpDecision, McpProfile,
    McpSessionState, tools_for_role,
};
