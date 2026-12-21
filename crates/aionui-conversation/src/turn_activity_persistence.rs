//! Persistence for TurnActivity snapshots (REQ-037 stage 2).
//!
//! The relay hands every emitted snapshot here. Structural/title/terminal
//! snapshots are written immediately; content-only refreshes are debounced to
//! `TURN_ACTIVITY_DB_DEBOUNCE_MS`. Failures are logged (counts/bytes/revision
//! only — never content) and never block or fail the stream.

use std::sync::Arc;

use aionui_api_types::{
    HeaderTitleKind, TitleSource, TurnActivity, TurnActivityBlock, TurnActivityBlockKind, TurnActivityBlockStatus,
    TurnActivityCounts, TurnActivityHeader, TurnActivityStatus,
};
use aionui_common::ErrorChain;
use aionui_db::{ITurnActivityRepository, TurnActivityRow};
use tracing::{debug, warn};

use crate::turn_activity::is_structural_change;

/// Debounce window for content-only DB writes.
pub(crate) const TURN_ACTIVITY_DB_DEBOUNCE_MS: i64 = 500;

fn status_wire(status: TurnActivityStatus) -> &'static str {
    match status {
        TurnActivityStatus::Running => "running",
        TurnActivityStatus::Done => "done",
        TurnActivityStatus::Failed => "failed",
        TurnActivityStatus::Denied => "denied",
        TurnActivityStatus::Blocked => "blocked",
        TurnActivityStatus::Stopped => "stopped",
    }
}

fn status_from_wire(raw: &str) -> Option<TurnActivityStatus> {
    serde_json::from_value(serde_json::Value::String(raw.to_owned())).ok()
}

/// Build the DB row from an emitted snapshot.
pub(crate) fn row_from_activity(
    conversation_id: &str,
    turn_id: &str,
    snapshot: &TurnActivity,
    now_ms: i64,
) -> Result<TurnActivityRow, serde_json::Error> {
    let header_json = serde_json::to_string(&snapshot.header)?;
    let blocks_json = serde_json::to_string(&snapshot.blocks)?;
    Ok(TurnActivityRow {
        conversation_id: conversation_id.to_owned(),
        turn_id: turn_id.to_owned(),
        assistant_msg_id: snapshot.assistant_msg_id.clone(),
        schema_version: i64::from(snapshot.schema_version),
        status: status_wire(snapshot.status).to_owned(),
        started_at_ms: snapshot.started_at_ms,
        ended_at_ms: snapshot.ended_at_ms,
        revision: snapshot.revision.min(i64::MAX as u64) as i64,
        header_json,
        blocks_json,
        truncated: snapshot.truncated,
        created_at_ms: now_ms,
        updated_at_ms: now_ms,
    })
}

/// Rebuild the DTO from a stored row; `None` when the stored JSON is corrupt.
pub(crate) fn activity_from_row(row: &TurnActivityRow) -> Option<TurnActivity> {
    let header: TurnActivityHeader = serde_json::from_str(&row.header_json).ok()?;
    let blocks = serde_json::from_str(&row.blocks_json).ok()?;
    let status = status_from_wire(&row.status)?;
    let schema_version = u32::try_from(row.schema_version).ok()?;
    let revision = u64::try_from(row.revision).ok()?;
    let mut snapshot = TurnActivity {
        schema_version,
        conversation_id: row.conversation_id.clone(),
        turn_id: row.turn_id.clone(),
        assistant_msg_id: row.assistant_msg_id.clone(),
        started_at_ms: row.started_at_ms,
        ended_at_ms: row.ended_at_ms,
        status,
        revision,
        header,
        blocks,
        truncated: row.truncated,
    };
    // Read-path defense: a recovered `stopped` row written by an older build
    // can still carry a stale WaitingApproval/Working header and running/blocked
    // blocks. Normalize on read so the DTO is always internally consistent.
    if snapshot.status == TurnActivityStatus::Stopped {
        let now_ms = snapshot.ended_at_ms.unwrap_or(row.updated_at_ms);
        normalize_stopped_snapshot(&mut snapshot, now_ms);
    }
    Some(snapshot)
}

/// Rewrite a snapshot into crash-recovery stopped semantics, matching live
/// `finish(Stopped)`: status=stopped, ended_at closed, every open block
/// (running/pending/blocked, recursively) closed to stopped, header title
/// `Stopped`/`Status` with elapsed, counts/step_count recomputed and title_rev
/// bumped only when the title actually changed (idempotent).
pub(crate) fn normalize_stopped_snapshot(snapshot: &mut TurnActivity, now_ms: i64) {
    let ended_at = snapshot.ended_at_ms.unwrap_or(now_ms);
    snapshot.status = TurnActivityStatus::Stopped;
    snapshot.ended_at_ms = Some(ended_at);
    for block in &mut snapshot.blocks {
        close_block_for_stopped(block, ended_at);
    }
    let (counts, step_count) = count_stopped_blocks(&snapshot.blocks);
    let header = &mut snapshot.header;
    let title_changed = header.title_kind != HeaderTitleKind::Stopped
        || header.title_source != TitleSource::Status
        || header.title_text.is_some()
        || header.title_label.is_some()
        || header.raw_tool_name.is_some();
    header.title_kind = HeaderTitleKind::Stopped;
    header.title_source = TitleSource::Status;
    header.title_text = None;
    header.title_label = None;
    header.raw_tool_name = None;
    header.elapsed_ms = Some((ended_at - snapshot.started_at_ms).max(0));
    header.counts = counts;
    header.step_count = step_count;
    if title_changed {
        header.title_rev = header.title_rev.saturating_add(1);
    }
}

fn close_block_for_stopped(block: &mut TurnActivityBlock, ended_at: i64) {
    if matches!(
        block.status,
        TurnActivityBlockStatus::Pending | TurnActivityBlockStatus::Running | TurnActivityBlockStatus::Blocked
    ) {
        block.status = TurnActivityBlockStatus::Stopped;
    }
    if block.status == TurnActivityBlockStatus::Stopped && block.ended_at_ms.is_none() {
        block.ended_at_ms = Some(ended_at);
    }
    for child in &mut block.children {
        close_block_for_stopped(child, ended_at);
    }
}

fn count_stopped_blocks(blocks: &[TurnActivityBlock]) -> (TurnActivityCounts, u32) {
    fn walk(block: &TurnActivityBlock, counts: &mut TurnActivityCounts, step_count: &mut u32) {
        if block.kind == TurnActivityBlockKind::ToolCall {
            *step_count = step_count.saturating_add(1);
        }
        if !matches!(
            block.kind,
            TurnActivityBlockKind::Thinking
                | TurnActivityBlockKind::TextNote
                | TurnActivityBlockKind::Status
                | TurnActivityBlockKind::ToolGroup
        ) {
            match block.status {
                TurnActivityBlockStatus::Pending | TurnActivityBlockStatus::Running => counts.running += 1,
                TurnActivityBlockStatus::Done => counts.done += 1,
                TurnActivityBlockStatus::Failed => counts.failed += 1,
                TurnActivityBlockStatus::Denied => counts.denied += 1,
                TurnActivityBlockStatus::Blocked => counts.blocked += 1,
                TurnActivityBlockStatus::Stopped => counts.stopped += 1,
            }
        }
        for child in &block.children {
            walk(child, counts, step_count);
        }
    }
    let mut counts = TurnActivityCounts::default();
    let mut step_count = 0u32;
    for block in blocks {
        walk(block, &mut counts, &mut step_count);
    }
    (counts, step_count)
}

/// Debounced DB writer for one turn's activity snapshots.
pub(crate) struct TurnActivityDbWriter {
    conversation_id: String,
    turn_id: String,
    user_id: String,
    repo: Option<Arc<dyn ITurnActivityRepository>>,
    hidden: bool,
    last_persisted: Option<TurnActivity>,
    pending: Option<TurnActivity>,
    pending_until_ms: Option<i64>,
    last_write_ms: Option<i64>,
}

impl TurnActivityDbWriter {
    pub(crate) fn new(
        conversation_id: String,
        turn_id: String,
        user_id: String,
        repo: Option<Arc<dyn ITurnActivityRepository>>,
        hidden: bool,
    ) -> Self {
        Self {
            conversation_id,
            turn_id,
            user_id,
            repo,
            hidden,
            last_persisted: None,
            pending: None,
            pending_until_ms: None,
            last_write_ms: None,
        }
    }

    fn enabled(&self) -> bool {
        self.repo.is_some() && !self.hidden
    }

    /// Offer one emitted snapshot. Returns the snapshot to persist immediately,
    /// or stores it as the debounced pending write and returns `None`.
    pub(crate) fn offer(&mut self, snapshot: TurnActivity, now_ms: i64) -> Option<TurnActivity> {
        if !self.enabled() {
            return None;
        }
        let terminal = matches!(
            snapshot.status,
            TurnActivityStatus::Done
                | TurnActivityStatus::Failed
                | TurnActivityStatus::Denied
                | TurnActivityStatus::Stopped
        );
        let structural = self
            .last_persisted
            .as_ref()
            .is_none_or(|previous| is_structural_change(previous, &snapshot));
        let due = self
            .last_write_ms
            .is_none_or(|last| now_ms.saturating_sub(last) >= TURN_ACTIVITY_DB_DEBOUNCE_MS);
        if terminal || structural || due {
            self.pending = None;
            self.pending_until_ms = None;
            self.last_write_ms = Some(now_ms);
            self.last_persisted = Some(snapshot.clone());
            return Some(snapshot);
        }
        self.pending = Some(snapshot);
        self.pending_until_ms = self
            .last_write_ms
            .map(|last| last.saturating_add(TURN_ACTIVITY_DB_DEBOUNCE_MS));
        None
    }

    pub(crate) fn next_deadline_ms(&self) -> Option<i64> {
        self.pending_until_ms
    }

    /// Take a pending snapshot once its debounce deadline has passed.
    pub(crate) fn take_due(&mut self, now_ms: i64) -> Option<TurnActivity> {
        let deadline = self.pending_until_ms?;
        if now_ms < deadline {
            return None;
        }
        let snapshot = self.pending.take()?;
        self.pending_until_ms = None;
        self.last_write_ms = Some(now_ms);
        self.last_persisted = Some(snapshot.clone());
        Some(snapshot)
    }

    /// Write one snapshot; failures are warn-logged and swallowed.
    pub(crate) async fn persist(&self, snapshot: TurnActivity, now_ms: i64) {
        let Some(repo) = self.repo.as_ref() else {
            return;
        };
        if self.hidden {
            return;
        }
        let row = match row_from_activity(&self.conversation_id, &self.turn_id, &snapshot, now_ms) {
            Ok(row) => row,
            Err(error) => {
                warn!(
                    conversation_id = %self.conversation_id,
                    turn_id = %self.turn_id,
                    revision = snapshot.revision,
                    error = %ErrorChain(&error),
                    "turn activity serialization failed"
                );
                return;
            }
        };
        let bytes = row.header_json.len() + row.blocks_json.len();
        match repo.upsert(&self.user_id, &row).await {
            Ok(true) => {
                debug!(
                    conversation_id = %self.conversation_id,
                    turn_id = %self.turn_id,
                    revision = snapshot.revision,
                    bytes,
                    truncated = snapshot.truncated,
                    "turn activity persisted"
                );
            }
            Ok(false) => {
                debug!(
                    conversation_id = %self.conversation_id,
                    turn_id = %self.turn_id,
                    revision = snapshot.revision,
                    "turn activity upsert skipped (stale revision or owner mismatch)"
                );
            }
            Err(error) => {
                warn!(
                    conversation_id = %self.conversation_id,
                    turn_id = %self.turn_id,
                    revision = snapshot.revision,
                    bytes,
                    truncated = snapshot.truncated,
                    error = %ErrorChain(&error),
                    "turn activity persist failed"
                );
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aionui_api_types::{
        HeaderTitleKind, TitleSource, TurnActivityBlock, TurnActivityBlockKind, TurnActivityBlockStatus,
        TurnActivityCounts, TurnActivityHeader,
    };
    use std::sync::Mutex;

    fn snapshot(revision: u64, status: TurnActivityStatus, title_text: Option<&str>) -> TurnActivity {
        TurnActivity {
            schema_version: 1,
            conversation_id: "conv-1".into(),
            turn_id: "turn-1".into(),
            assistant_msg_id: Some("msg-1".into()),
            started_at_ms: 1_000,
            ended_at_ms: None,
            status,
            revision,
            header: TurnActivityHeader {
                title_kind: HeaderTitleKind::Working,
                title_text: title_text.map(str::to_owned),
                title_label: None,
                raw_tool_name: None,
                title_source: TitleSource::Fallback,
                elapsed_ms: None,
                step_count: 0,
                counts: TurnActivityCounts::default(),
                title_rev: 1,
            },
            blocks: vec![TurnActivityBlock {
                id: "text:1".into(),
                seq: 1,
                kind: TurnActivityBlockKind::TextNote,
                status: TurnActivityBlockStatus::Running,
                started_at_ms: 1_000,
                ended_at_ms: None,
                parent_id: None,
                title_kind: None,
                title_text: None,
                label: None,
                raw_name: None,
                description: None,
                detail_ref: None,
                progress: None,
                group_kind: None,
                subagent: None,
                children: Vec::new(),
            }],
            truncated: false,
        }
    }

    #[test]
    fn row_round_trip_preserves_snapshot_fields() {
        let snap = snapshot(3, TurnActivityStatus::Done, Some("done"));
        let row = row_from_activity("conv-1", "turn-1", &snap, 5_000).unwrap();
        assert_eq!(row.revision, 3);
        assert_eq!(row.status, "done");
        assert_eq!(row.updated_at_ms, 5_000);
        let back = activity_from_row(&row).unwrap();
        assert_eq!(back, snap);
    }

    #[test]
    fn large_snapshot_with_tool_group_children_round_trips() {
        let mut snap = snapshot(1, TurnActivityStatus::Done, Some("done"));
        let template = snap.blocks[0].clone();
        let mut blocks: Vec<TurnActivityBlock> = (0..148)
            .map(|i| {
                let mut block = template.clone();
                block.id = format!("b{i}");
                block.seq = i as u64 + 1;
                block.kind = TurnActivityBlockKind::ToolCall;
                block.status = TurnActivityBlockStatus::Done;
                block
            })
            .collect();
        let mut group = template.clone();
        group.id = "parallel:1".into();
        group.seq = 149;
        group.kind = TurnActivityBlockKind::ToolGroup;
        group.status = TurnActivityBlockStatus::Done;
        group.children = (0..52)
            .map(|i| {
                let mut child = template.clone();
                child.id = format!("g-c{i}");
                child.seq = 150 + i as u64;
                child.kind = TurnActivityBlockKind::ToolCall;
                child.status = TurnActivityBlockStatus::Done;
                child.parent_id = Some("parallel:1".into());
                child
            })
            .collect();
        blocks.push(group);
        snap.blocks = blocks;
        snap.header.step_count = 200;
        snap.header.counts.done = 200;

        let row = row_from_activity("conv-1", "turn-1", &snap, 5_000).unwrap();
        assert!(row.blocks_json.len() > 200 * 100);
        let back = activity_from_row(&row).unwrap();
        assert_eq!(back, snap);
        assert_eq!(back.blocks.len(), 149);
        assert_eq!(back.blocks[148].children.len(), 52);
    }

    #[test]
    fn corrupt_row_is_rejected() {
        let snap = snapshot(1, TurnActivityStatus::Running, None);
        let mut row = row_from_activity("conv-1", "turn-1", &snap, 1_000).unwrap();
        row.header_json = "not json".into();
        assert!(activity_from_row(&row).is_none());
    }

    #[test]
    fn debounce_merges_content_and_flushes_structure_or_terminal_immediately() {
        let repo: Arc<dyn ITurnActivityRepository> = Arc::new(NoopRepo::default());
        let mut writer =
            TurnActivityDbWriter::new("conv-1".into(), "turn-1".into(), "user-1".into(), Some(repo), false);
        // First snapshot immediate.
        assert!(
            writer
                .offer(snapshot(1, TurnActivityStatus::Running, Some("a")), 1_000)
                .is_some()
        );
        // Content-only title_text change within 500ms is debounced.
        assert!(
            writer
                .offer(snapshot(2, TurnActivityStatus::Running, Some("ab")), 1_100)
                .is_none()
        );
        assert_eq!(writer.next_deadline_ms(), Some(1_500));
        // Still before deadline.
        assert!(writer.take_due(1_400).is_none());
        // Due.
        assert_eq!(writer.take_due(1_500).unwrap().revision, 2);
        // Structural (terminal) is immediate even inside the window.
        assert!(
            writer
                .offer(snapshot(3, TurnActivityStatus::Done, Some("ab")), 1_600)
                .is_some()
        );
    }

    #[test]
    fn hidden_turns_never_write() {
        let repo: Arc<dyn ITurnActivityRepository> = Arc::new(NoopRepo::default());
        let mut writer = TurnActivityDbWriter::new("conv-1".into(), "turn-1".into(), "user-1".into(), Some(repo), true);
        assert!(
            writer
                .offer(snapshot(1, TurnActivityStatus::Done, None), 1_000)
                .is_none()
        );
        assert_eq!(writer.next_deadline_ms(), None);
    }

    #[derive(Default)]
    struct NoopRepo {
        rows: Mutex<Vec<TurnActivityRow>>,
    }

    #[async_trait::async_trait]
    impl ITurnActivityRepository for NoopRepo {
        async fn upsert(&self, _user_id: &str, row: &TurnActivityRow) -> Result<bool, aionui_db::DbError> {
            self.rows.lock().unwrap().push(row.clone());
            Ok(true)
        }
        async fn get(
            &self,
            _user_id: &str,
            _conversation_id: &str,
            _turn_id: &str,
        ) -> Result<Option<TurnActivityRow>, aionui_db::DbError> {
            Ok(None)
        }
        async fn list_page(
            &self,
            _user_id: &str,
            _conversation_id: &str,
            _params: &aionui_db::TurnActivityPageParams,
        ) -> Result<aionui_db::TurnActivityPageResult, aionui_db::DbError> {
            Ok(Default::default())
        }
        async fn list_unfinished(&self) -> Result<Vec<aionui_db::UnfinishedTurnActivityRow>, aionui_db::DbError> {
            Ok(Vec::new())
        }
    }

    #[test]
    fn normalize_stopped_snapshot_closes_header_blocks_and_counts() {
        use aionui_api_types::{ActivityDetailRef, TurnActivityBlockKind, TurnActivityBlockStatus};
        let mut snap = snapshot(2, TurnActivityStatus::Blocked, Some("waiting"));
        snap.header.title_kind = HeaderTitleKind::WaitingApproval;
        snap.header.title_source = TitleSource::Status;
        snap.blocks = vec![
            TurnActivityBlock {
                id: "perm:req-1".into(),
                seq: 1,
                kind: TurnActivityBlockKind::Permission,
                status: TurnActivityBlockStatus::Blocked,
                started_at_ms: 1_000,
                ended_at_ms: None,
                parent_id: None,
                title_kind: Some(HeaderTitleKind::WaitingApproval),
                title_text: Some("Write file".into()),
                label: None,
                raw_name: None,
                description: None,
                detail_ref: Some(ActivityDetailRef {
                    message_id: None,
                    call_id: Some("req-1".into()),
                    source: Some("permission".into()),
                }),
                progress: None,
                group_kind: None,
                subagent: None,
                children: Vec::new(),
            },
            TurnActivityBlock {
                id: "parallel:1".into(),
                seq: 2,
                kind: TurnActivityBlockKind::ToolGroup,
                status: TurnActivityBlockStatus::Running,
                started_at_ms: 1_000,
                ended_at_ms: None,
                parent_id: None,
                title_kind: Some(HeaderTitleKind::ParallelTasks),
                title_text: None,
                label: None,
                raw_name: None,
                description: None,
                detail_ref: None,
                progress: None,
                group_kind: Some(aionui_api_types::ToolGroupKind::ParallelTasks),
                subagent: None,
                children: vec![TurnActivityBlock {
                    id: "call-1".into(),
                    seq: 3,
                    kind: TurnActivityBlockKind::ToolCall,
                    status: TurnActivityBlockStatus::Running,
                    started_at_ms: 1_000,
                    ended_at_ms: None,
                    parent_id: Some("parallel:1".into()),
                    title_kind: Some(HeaderTitleKind::ToolStep),
                    title_text: None,
                    label: None,
                    raw_name: Some("Bash".into()),
                    description: None,
                    detail_ref: None,
                    progress: None,
                    group_kind: None,
                    subagent: None,
                    children: Vec::new(),
                }],
            },
        ];
        let title_rev_before = snap.header.title_rev;
        normalize_stopped_snapshot(&mut snap, 9_000);
        assert_eq!(snap.status, TurnActivityStatus::Stopped);
        assert_eq!(snap.ended_at_ms, Some(9_000));
        assert_eq!(snap.header.title_kind, HeaderTitleKind::Stopped);
        assert_eq!(snap.header.title_source, TitleSource::Status);
        assert!(snap.header.title_text.is_none());
        assert_eq!(snap.header.elapsed_ms, Some(8_000));
        assert_eq!(snap.header.title_rev, title_rev_before + 1);
        assert_eq!(snap.header.step_count, 1);
        assert_eq!(snap.header.counts.running, 0);
        assert_eq!(snap.header.counts.blocked, 0);
        assert_eq!(snap.header.counts.stopped, 2, "permission + tool_call counted stopped");
        for block in &snap.blocks {
            assert_eq!(block.status, TurnActivityBlockStatus::Stopped);
            for child in &block.children {
                assert_eq!(child.status, TurnActivityBlockStatus::Stopped);
                assert_eq!(child.ended_at_ms, Some(9_000));
            }
        }
        // Idempotent: second normalize keeps status/title_rev/counts stable.
        let header_after_first = snap.header.clone();
        normalize_stopped_snapshot(&mut snap, 12_000);
        assert_eq!(
            snap.header, header_after_first,
            "second normalize must be a no-op for header"
        );
    }

    #[test]
    fn activity_from_row_normalizes_legacy_stopped_rows_on_read() {
        let mut snap = snapshot(4, TurnActivityStatus::Blocked, Some("waiting"));
        snap.header.title_kind = HeaderTitleKind::WaitingApproval;
        snap.header.title_source = TitleSource::Status;
        let mut row = row_from_activity("conv-1", "turn-1", &snap, 5_000).unwrap();
        // Simulate the old cb719881 recovery: status column flipped, JSON stale.
        row.status = "stopped".into();
        row.ended_at_ms = Some(8_000);
        row.revision = 5;
        let back = activity_from_row(&row).unwrap();
        assert_eq!(back.status, TurnActivityStatus::Stopped);
        assert_eq!(back.header.title_kind, HeaderTitleKind::Stopped);
        assert_eq!(back.header.title_source, TitleSource::Status);
        assert_eq!(back.ended_at_ms, Some(8_000));
        assert_eq!(back.revision, 5);
        assert!(
            back.blocks
                .iter()
                .all(|b| b.status != TurnActivityBlockStatus::Running && b.status != TurnActivityBlockStatus::Blocked)
        );
    }
}
