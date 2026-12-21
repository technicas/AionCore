//! Persistence for TurnActivity snapshots (REQ-037 stage 2).
//!
//! The relay hands every emitted snapshot here. Structural/title/terminal
//! snapshots are written immediately; content-only refreshes are debounced to
//! `TURN_ACTIVITY_DB_DEBOUNCE_MS`. Failures are logged (counts/bytes/revision
//! only — never content) and never block or fail the stream.

use std::sync::Arc;

use aionui_api_types::{
    HeaderTitleKind, TitleSource, TurnActivity, TurnActivityBlock, TurnActivityBlockStatus, TurnActivityHeader,
    TurnActivityStatus,
};
use aionui_common::ErrorChain;
use aionui_db::{ITurnActivityRepository, TurnActivityRow};
use tracing::{debug, info, warn};

use crate::turn_activity::{count_activity_blocks, is_structural_change, recount_snapshot_counts};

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
    let (counts, step_count) = count_activity_blocks(&snapshot.blocks);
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

/// Apply one out-of-turn card refresh to a stored snapshot (REQ-044 ③).
///
/// Only the blocks whose `id` is in `block_refs` (top-level or nested
/// children) are touched: status and `ended_at_ms`. A running refresh never
/// reopens a terminal block; a terminal refresh updates the status (and sets
/// `ended_at_ms` when the block had none or moves to a different terminal
/// status). Returns `true` when anything changed.
pub(crate) fn apply_card_refresh_to_snapshot(
    snapshot: &mut TurnActivity,
    block_refs: &[String],
    status: TurnActivityBlockStatus,
    now_ms: i64,
) -> bool {
    if block_refs.is_empty() {
        return false;
    }
    // Card refreshes carry only running or terminal tool states.
    if !matches!(
        status,
        TurnActivityBlockStatus::Running
            | TurnActivityBlockStatus::Done
            | TurnActivityBlockStatus::Failed
            | TurnActivityBlockStatus::Stopped
    ) {
        return false;
    }
    fn walk(
        block: &mut TurnActivityBlock,
        block_refs: &[String],
        status: TurnActivityBlockStatus,
        now_ms: i64,
        changed: &mut bool,
    ) {
        if block_refs.iter().any(|block_ref| block_ref == &block.id) {
            if status == TurnActivityBlockStatus::Running {
                // A late running heartbeat never reopens a terminal block.
                if !block.status.is_terminal_status()
                    && (block.status != TurnActivityBlockStatus::Running || block.ended_at_ms.is_some())
                {
                    block.status = TurnActivityBlockStatus::Running;
                    block.ended_at_ms = None;
                    *changed = true;
                }
            } else if block.status != status || block.ended_at_ms.is_none() {
                block.status = status;
                block.ended_at_ms = Some(now_ms);
                *changed = true;
            }
        }
        for child in &mut block.children {
            walk(child, block_refs, status, now_ms, changed);
        }
    }
    let mut changed = false;
    for block in &mut snapshot.blocks {
        walk(block, block_refs, status, now_ms, &mut changed);
    }
    changed
}

/// Build the next snapshot for a stored row after a card refresh: returns
/// `None` when the stored JSON is malformed or no matching block changed.
/// The returned snapshot carries `revision = stored + 1` and recomputed
/// header counts/step_count; callers upsert it through the strict-revision
/// repository guard.
pub(crate) fn card_refresh_row_update(
    row: &TurnActivityRow,
    block_refs: &[String],
    status: TurnActivityBlockStatus,
    now_ms: i64,
) -> Option<TurnActivity> {
    let mut snapshot = activity_from_row(row)?;
    if !apply_card_refresh_to_snapshot(&mut snapshot, block_refs, status, now_ms) {
        return None;
    }
    recount_snapshot_counts(&mut snapshot);
    snapshot.revision = snapshot.revision.saturating_add(1);
    Some(snapshot)
}

/// Locate the stored turn that owns one of `block_refs`, apply the card
/// refresh to it and persist the result with `revision = stored + 1`.
///
/// Returns the persisted snapshot only when the repository accepted the write
/// (`true` — a stale revision or owner mismatch returns `None`, so callers
/// never broadcast a snapshot that lost the race). Lookup/persist failures are
/// warn-logged and swallowed: a card refresh must never fail the stream.
pub(crate) async fn write_back_card_refresh(
    repo: &Arc<dyn ITurnActivityRepository>,
    user_id: &str,
    conversation_id: &str,
    block_refs: &[String],
    status: TurnActivityBlockStatus,
    now_ms: i64,
) -> Option<TurnActivity> {
    for block_ref in block_refs {
        let row = match repo.find_by_block_ref(user_id, conversation_id, block_ref).await {
            Ok(Some(row)) => row,
            Ok(None) => continue,
            Err(error) => {
                warn!(
                    conversation_id = %conversation_id,
                    block_ref = %block_ref,
                    error = %ErrorChain(&error),
                    "turn activity block ref lookup failed"
                );
                return None;
            }
        };
        let snapshot = card_refresh_row_update(&row, block_refs, status, now_ms)?;
        let updated_row = match row_from_activity(conversation_id, &row.turn_id, &snapshot, now_ms) {
            Ok(updated_row) => updated_row,
            Err(error) => {
                warn!(
                    conversation_id = %conversation_id,
                    turn_id = %row.turn_id,
                    revision = snapshot.revision,
                    error = %ErrorChain(&error),
                    "turn activity card refresh serialization failed"
                );
                return None;
            }
        };
        match repo.upsert(user_id, &updated_row).await {
            Ok(true) => {
                info!(
                    conversation_id = %conversation_id,
                    turn_id = %row.turn_id,
                    revision = snapshot.revision,
                    block_ref = %block_ref,
                    status = ?status,
                    "turn activity updated from out-of-turn card refresh"
                );
                return Some(snapshot);
            }
            Ok(false) => {
                debug!(
                    conversation_id = %conversation_id,
                    turn_id = %row.turn_id,
                    revision = snapshot.revision,
                    block_ref = %block_ref,
                    "turn activity card refresh upsert skipped (stale revision or owner mismatch)"
                );
                return None;
            }
            Err(error) => {
                warn!(
                    conversation_id = %conversation_id,
                    turn_id = %row.turn_id,
                    revision = snapshot.revision,
                    error = %ErrorChain(&error),
                    "turn activity card refresh persist failed"
                );
                return None;
            }
        }
    }
    None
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
    fn substep_children_round_trip_through_db_row() {
        let mut snap = snapshot(2, TurnActivityStatus::Running, None);
        let template = snap.blocks[0].clone();
        let mut parent = template.clone();
        parent.id = "sa_1".into();
        parent.seq = 1;
        parent.kind = TurnActivityBlockKind::ToolGroup;
        parent.status = TurnActivityBlockStatus::Running;
        parent.group_kind = Some(aionui_api_types::ToolGroupKind::Workflow);
        let mut child = template.clone();
        child.id = "substep:sa_1:0".into();
        child.seq = 2;
        child.kind = TurnActivityBlockKind::ToolCall;
        child.status = TurnActivityBlockStatus::Failed;
        child.parent_id = Some("sa_1".into());
        child.raw_name = Some("Read".into());
        child.ended_at_ms = Some(1_050);
        parent.children = vec![child];
        snap.blocks = vec![parent];
        crate::turn_activity::recount_snapshot_counts(&mut snap);

        let row = row_from_activity("conv-1", "turn-1", &snap, 2_000).unwrap();
        let back = activity_from_row(&row).unwrap();
        assert_eq!(back, snap);
        assert_eq!(back.blocks[0].children.len(), 1);
        assert_eq!(back.blocks[0].children[0].id, "substep:sa_1:0");
        assert_eq!(back.blocks[0].children[0].status, TurnActivityBlockStatus::Failed);
        assert_eq!(back.header.step_count, 1);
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
        async fn find_by_block_ref(
            &self,
            _user_id: &str,
            _conversation_id: &str,
            _block_ref: &str,
        ) -> Result<Option<TurnActivityRow>, aionui_db::DbError> {
            Ok(None)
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

    /// Snapshot with one background-task card block (id = call id, progress
    /// BackgroundTask) plus an unrelated tool block, so count recomputation is
    /// observable.
    fn bg_snapshot(
        revision: u64,
        block_id: &str,
        block_status: TurnActivityBlockStatus,
        ended_at_ms: Option<i64>,
    ) -> TurnActivity {
        let mut snap = snapshot(revision, TurnActivityStatus::Done, Some("done"));
        snap.blocks = vec![TurnActivityBlock {
            id: block_id.into(),
            seq: 1,
            kind: TurnActivityBlockKind::ToolCall,
            status: block_status,
            started_at_ms: 1_000,
            ended_at_ms,
            parent_id: None,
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
        }];
        snap.header.counts = TurnActivityCounts::default();
        snap.header.step_count = 1;
        match block_status {
            TurnActivityBlockStatus::Running | TurnActivityBlockStatus::Pending => snap.header.counts.running = 1,
            TurnActivityBlockStatus::Done => snap.header.counts.done = 1,
            TurnActivityBlockStatus::Failed => snap.header.counts.failed = 1,
            TurnActivityBlockStatus::Denied => snap.header.counts.denied = 1,
            TurnActivityBlockStatus::Blocked => snap.header.counts.blocked = 1,
            TurnActivityBlockStatus::Stopped => snap.header.counts.stopped = 1,
        }
        snap
    }

    #[test]
    fn card_refresh_marks_matching_block_completed_failed_and_cancelled() {
        let refs = vec!["call-bg".to_string()];
        for (target, done, failed, stopped) in [
            (TurnActivityBlockStatus::Done, 1u32, 0u32, 0u32),
            (TurnActivityBlockStatus::Failed, 0, 1, 0),
            (TurnActivityBlockStatus::Stopped, 0, 0, 1),
        ] {
            let mut snap = bg_snapshot(3, "call-bg", TurnActivityBlockStatus::Running, None);
            assert!(apply_card_refresh_to_snapshot(&mut snap, &refs, target, 9_000));
            assert_eq!(snap.blocks[0].status, target);
            assert_eq!(snap.blocks[0].ended_at_ms, Some(9_000));
            assert_eq!(snap.blocks[0].id, "call-bg", "block identity untouched");
            assert_eq!(snap.blocks[0].started_at_ms, 1_000, "start time untouched");

            // card_refresh_row_update bumps the revision and recomputes counts.
            let row = row_from_activity(
                "conv-1",
                "turn-1",
                &bg_snapshot(3, "call-bg", TurnActivityBlockStatus::Running, None),
                8_000,
            )
            .unwrap();
            let updated = card_refresh_row_update(&row, &refs, target, 9_000).expect("matching block must change");
            assert_eq!(updated.revision, 4, "revision = stored + 1");
            assert_eq!(updated.blocks[0].status, target);
            assert_eq!(updated.blocks[0].ended_at_ms, Some(9_000));
            assert_eq!(updated.header.counts.running, 0);
            assert_eq!(updated.header.counts.done, done);
            assert_eq!(updated.header.counts.failed, failed);
            assert_eq!(updated.header.counts.stopped, stopped);
            assert_eq!(updated.header.step_count, 1);
        }
    }

    #[test]
    fn card_refresh_matches_nested_child_block_by_ref() {
        let mut snap = bg_snapshot(2, "group-1", TurnActivityBlockStatus::Done, Some(1_500));
        snap.blocks[0].children = vec![TurnActivityBlock {
            id: "child-bg".into(),
            seq: 2,
            kind: TurnActivityBlockKind::ToolCall,
            status: TurnActivityBlockStatus::Running,
            started_at_ms: 1_000,
            ended_at_ms: None,
            parent_id: Some("group-1".into()),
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
        }];
        let refs = vec!["child-bg".to_string()];
        assert!(apply_card_refresh_to_snapshot(
            &mut snap,
            &refs,
            TurnActivityBlockStatus::Failed,
            9_000
        ));
        assert_eq!(snap.blocks[0].status, TurnActivityBlockStatus::Done, "parent untouched");
        assert_eq!(snap.blocks[0].children[0].status, TurnActivityBlockStatus::Failed);
        assert_eq!(snap.blocks[0].children[0].ended_at_ms, Some(9_000));
    }

    /// REQ-037 L7: a persisted legacy snapshot can hold the same BackgroundTask
    /// block top-level and nested under its parent ToolCall. Card-refresh
    /// recomputation (P5-1080 `card_refresh_row_update`) must count it once.
    #[test]
    fn card_refresh_counts_duplicate_nested_block_copy_once() {
        let mut snap = bg_snapshot(2, "call-1", TurnActivityBlockStatus::Running, None);
        let mut child = snap.blocks[0].clone();
        child.id = "bg:task-1".into();
        child.kind = TurnActivityBlockKind::BackgroundTask;
        child.status = TurnActivityBlockStatus::Running;
        child.parent_id = Some("call-1".into());
        child.seq = 2;
        snap.blocks[0].children = vec![child.clone()];
        snap.blocks.push(child);
        snap.header.counts = TurnActivityCounts::default();
        snap.header.counts.running = 2;
        snap.header.step_count = 1;
        let row = row_from_activity("conv-1", "turn-1", &snap, 8_000).unwrap();

        let updated = card_refresh_row_update(&row, &["call-1".to_string()], TurnActivityBlockStatus::Done, 9_000)
            .expect("matching block must change");

        assert_eq!(updated.header.counts.done, 1);
        assert_eq!(updated.header.counts.running, 1, "bg:task-1 counted once");
        assert_eq!(updated.header.step_count, 1);
        assert_eq!(updated.blocks[0].children.len(), 1);
    }

    /// REQ-037 L7: stopped read-path normalization uses the same unique-id
    /// counting rule for legacy duplicated child copies.
    #[test]
    fn normalize_stopped_counts_duplicate_nested_block_copy_once() {
        let mut snap = bg_snapshot(2, "call-1", TurnActivityBlockStatus::Running, None);
        let mut child = snap.blocks[0].clone();
        child.id = "bg:task-1".into();
        child.kind = TurnActivityBlockKind::BackgroundTask;
        child.status = TurnActivityBlockStatus::Running;
        child.parent_id = Some("call-1".into());
        child.seq = 2;
        snap.blocks[0].children = vec![child.clone()];
        snap.blocks.push(child);

        normalize_stopped_snapshot(&mut snap, 9_000);

        assert_eq!(snap.header.counts.stopped, 2, "call-1 + bg:task-1 once");
        assert_eq!(snap.header.step_count, 1);
    }

    #[test]
    fn card_refresh_running_never_reopens_terminal_block_and_noops_when_unchanged() {
        let refs = vec!["call-bg".to_string()];
        // Terminal block stays terminal on a late running heartbeat.
        let mut terminal = bg_snapshot(4, "call-bg", TurnActivityBlockStatus::Done, Some(5_000));
        assert!(!apply_card_refresh_to_snapshot(
            &mut terminal,
            &refs,
            TurnActivityBlockStatus::Running,
            9_000
        ));
        assert_eq!(terminal.blocks[0].status, TurnActivityBlockStatus::Done);
        assert_eq!(terminal.blocks[0].ended_at_ms, Some(5_000));

        // Already running without ended_at: no-op.
        let mut running = bg_snapshot(4, "call-bg", TurnActivityBlockStatus::Running, None);
        assert!(!apply_card_refresh_to_snapshot(
            &mut running,
            &refs,
            TurnActivityBlockStatus::Running,
            9_000
        ));

        // Same terminal status with ended_at already set: no-op.
        let mut done = bg_snapshot(4, "call-bg", TurnActivityBlockStatus::Done, Some(5_000));
        assert!(!apply_card_refresh_to_snapshot(
            &mut done,
            &refs,
            TurnActivityBlockStatus::Done,
            9_000
        ));

        // Same terminal status but missing ended_at: fills ended_at (a change).
        let mut open_done = bg_snapshot(4, "call-bg", TurnActivityBlockStatus::Done, None);
        assert!(apply_card_refresh_to_snapshot(
            &mut open_done,
            &refs,
            TurnActivityBlockStatus::Done,
            9_000
        ));
        assert_eq!(open_done.blocks[0].ended_at_ms, Some(9_000));
    }

    #[test]
    fn card_refresh_without_matching_block_changes_nothing() {
        let refs = vec!["missing-call".to_string()];
        let mut snap = bg_snapshot(2, "call-bg", TurnActivityBlockStatus::Running, None);
        let before = snap.clone();
        assert!(!apply_card_refresh_to_snapshot(
            &mut snap,
            &refs,
            TurnActivityBlockStatus::Done,
            9_000
        ));
        assert_eq!(snap, before);

        let row = row_from_activity("conv-1", "turn-1", &snap, 8_000).unwrap();
        assert!(card_refresh_row_update(&row, &refs, TurnActivityBlockStatus::Done, 9_000).is_none());
    }

    #[tokio::test]
    async fn card_refresh_stale_revision_does_not_overwrite_newer_stored_snapshot() {
        use aionui_db::models::ConversationRow;
        use aionui_db::{
            IConversationRepository, IUserRepository, SqliteConversationRepository, SqliteTurnActivityRepository,
            SqliteUserRepository,
        };
        let db = aionui_db::init_database_memory().await.unwrap();
        let user = SqliteUserRepository::new(db.pool().clone())
            .create_user("user-1", "hash")
            .await
            .unwrap();
        let user_id = user.id;
        let conv_repo = SqliteConversationRepository::new(db.pool().clone());
        conv_repo
            .create(&ConversationRow {
                id: "conv-1".into(),
                user_id: user_id.clone(),
                name: "test".into(),
                r#type: "aionrs".into(),
                extra: "{}".into(),
                model: None,
                status: Some("pending".into()),
                source: Some("aionui".into()),
                channel_chat_id: None,
                pinned: false,
                pinned_at: None,
                created_at: 1_000,
                updated_at: 1_000,
                project_id: None,
                folder_id: None,
                name_source: None,
            })
            .await
            .unwrap();
        let repo: Arc<dyn ITurnActivityRepository> = Arc::new(SqliteTurnActivityRepository::new(db.pool().clone()));
        let seed = bg_snapshot(1, "call-bg", TurnActivityBlockStatus::Running, None);
        let seed_row = row_from_activity("conv-1", "turn-1", &seed, 1_000).unwrap();
        assert!(repo.upsert(&user_id, &seed_row).await.unwrap());

        // Writer A reads revision 1 and prepares revision 2.
        let stale_row = repo.get(&user_id, "conv-1", "turn-1").await.unwrap().unwrap();
        let stale_update = card_refresh_row_update(
            &stale_row,
            &["call-bg".to_string()],
            TurnActivityBlockStatus::Failed,
            5_000,
        )
        .expect("stale read still yields a candidate");
        assert_eq!(stale_update.revision, 2);

        // Writer B lands revision 5 (a newer writer) before A writes.
        let mut newer = bg_snapshot(5, "call-bg", TurnActivityBlockStatus::Stopped, Some(4_000));
        newer.revision = 5;
        let newer_row = row_from_activity("conv-1", "turn-1", &newer, 4_000).unwrap();
        assert!(repo.upsert(&user_id, &newer_row).await.unwrap());

        // Writer A's stale revision 2 loses the strict guard.
        let stale_candidate = row_from_activity("conv-1", "turn-1", &stale_update, 5_000).unwrap();
        assert!(!repo.upsert(&user_id, &stale_candidate).await.unwrap());
        let stored = repo.get(&user_id, "conv-1", "turn-1").await.unwrap().unwrap();
        assert_eq!(stored.revision, 5);
        let stored_snap = activity_from_row(&stored).unwrap();
        assert_eq!(stored_snap.blocks[0].status, TurnActivityBlockStatus::Stopped);
        assert_eq!(stored_snap.blocks[0].ended_at_ms, Some(4_000));
    }
}
