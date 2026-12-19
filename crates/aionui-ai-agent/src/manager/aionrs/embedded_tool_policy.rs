//! Embedded aionrs tool policy (BUG-122).
//!
//! AionCore delivers skills to the embedded aionrs backend through the
//! system-prompt skill index and the helper CLI (`injected` mode), not through
//! aionrs's native `Skill` tool. aionrs registers that tool unconditionally
//! with the skills loaded from the workspace, so without this policy it would
//! be advertised with an empty registry and fail every invocation. Denying
//! `Skill` hides it from the tool surface while keeping every other built-in
//! and dynamically registered MCP tool available.

use aion_agent::tool_policy::ToolPolicy;

/// Tool policy applied to every embedded aionrs bootstrap (session agent and
/// provider health probe alike).
pub(crate) fn aionrs_embedded_tool_policy() -> ToolPolicy {
    ToolPolicy::deny(["Skill"])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn denies_skill_tool_and_keeps_other_tools_available() {
        let policy = aionrs_embedded_tool_policy();

        assert!(!policy.allows("Skill"), "native Skill tool must be excluded");
        for allowed in ["Read", "Write", "Edit", "ExecCommand", "ToolSearch", "mcp__team__send"] {
            assert!(policy.allows(allowed), "{allowed} must stay available");
        }
    }
}
