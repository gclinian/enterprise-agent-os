//! Tool layer: the permission-enforcing registry, the bundled mock enterprise backend,
//! and the MCP adapter boundary.

pub mod base;
pub mod mcp_bridge;
pub mod mock_enterprise;

pub use base::{
    EnterpriseTool, ToolDefinition, ToolError, ToolExecutionContext, ToolProvider, ToolRegistry,
    ToolRiskLevel,
};
