//! Working-evidence fingerprint for solo Goal no-progress detection.

use aionui_db::GoalProgressEvidence;

/// FNV-1a 64-bit hash of the working-evidence watermark. Pure and stable:
/// identical evidence always yields the same string, and any change in visible
/// tool-call messages or artifacts changes it.
pub fn goal_progress_fingerprint(evidence: &GoalProgressEvidence) -> String {
    const OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
    const PRIME: u64 = 0x0000_0100_0000_01b3;
    let mut hash = OFFSET;
    let mut feed = |bytes: &[u8]| {
        for byte in bytes {
            hash ^= u64::from(*byte);
            hash = hash.wrapping_mul(PRIME);
        }
    };
    feed(evidence.tool_count.to_string().as_bytes());
    feed(b"|");
    feed(evidence.tool_latest_id.as_deref().unwrap_or("").as_bytes());
    feed(b"|");
    feed(
        evidence
            .tool_latest_created_at
            .map(|value| value.to_string())
            .unwrap_or_default()
            .as_bytes(),
    );
    feed(b"|");
    feed(evidence.tool_latest_content.as_deref().unwrap_or("").as_bytes());
    feed(b"|");
    feed(evidence.artifact_count.to_string().as_bytes());
    feed(b"|");
    feed(evidence.artifact_latest_id.as_deref().unwrap_or("").as_bytes());
    feed(b"|");
    feed(
        evidence
            .artifact_latest_created_at
            .map(|value| value.to_string())
            .unwrap_or_default()
            .as_bytes(),
    );
    format!("{hash:016x}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fingerprint_is_stable_for_identical_evidence() {
        let evidence = GoalProgressEvidence {
            tool_count: 2,
            tool_latest_id: Some("t2".to_owned()),
            tool_latest_created_at: Some(50),
            tool_latest_content: Some("{\"name\":\"Read\"}".to_owned()),
            artifact_count: 1,
            artifact_latest_id: Some("a1".to_owned()),
            artifact_latest_created_at: Some(60),
        };
        assert_eq!(
            goal_progress_fingerprint(&evidence),
            goal_progress_fingerprint(&evidence)
        );
        assert_eq!(goal_progress_fingerprint(&GoalProgressEvidence::default()).len(), 16);
    }

    #[test]
    fn fingerprint_changes_with_tool_or_artifact_evidence() {
        let base = GoalProgressEvidence::default();
        let other = goal_progress_fingerprint(&base);

        let mut more_tools = base.clone();
        more_tools.tool_count = 1;
        more_tools.tool_latest_id = Some("t1".to_owned());
        assert_ne!(goal_progress_fingerprint(&more_tools), other);

        let mut more_artifacts = base.clone();
        more_artifacts.artifact_count = 1;
        more_artifacts.artifact_latest_id = Some("a1".to_owned());
        assert_ne!(goal_progress_fingerprint(&more_artifacts), other);

        let mut changed = more_tools.clone();
        changed.tool_latest_content = Some("{\"name\":\"Write\"}".to_owned());
        assert_ne!(
            goal_progress_fingerprint(&changed),
            goal_progress_fingerprint(&more_tools)
        );
    }
}
