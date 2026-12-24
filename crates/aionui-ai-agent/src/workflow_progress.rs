//! Live progress projection for a running claude Workflow.
//!
//! A Workflow is non-blocking: the `Workflow` tool call completes the instant the
//! workflow is launched, and everything that happens afterwards — for tens of
//! seconds or many minutes — arrives ONLY as `system/task_progress` frames. Those
//! became `SubagentUpdate` / `SubagentDetail` / `WorkflowPhase`, which the session
//! pump used purely to decide when a turn may end. Nothing reached the user, so
//! the conversation looked frozen for the whole flight.
//!
//! This module accumulates those events into a roster and renders it into the two
//! frames the frontend already knows how to draw. The pump owns the ledger; every
//! rendering decision lives here as a pure function over [`WorkflowCard`], so the
//! display format can be iterated without touching the pump.
//!
//! Two properties of the upstream data drive the whole design:
//!
//! 1. **`workflow_progress[]` is a delta, not a snapshot.** Most frames describe a
//!    single agent. The roster therefore has to be accumulated here; rendering a
//!    frame on its own would show one agent and hide the rest.
//! 2. **The emitted `tool_group` must always carry the FULL roster in a stable
//!    order.** `persist_tool_group` replaces the row's entire content and keys the
//!    row by the FIRST entry's `call_id`, so a partial list erases the agents left
//!    out and a reordered list starts a second row.

use std::collections::{BTreeMap, BTreeSet};

use aionui_session::WorkflowLoopState;

use crate::protocol::events::tool_call::{
    BackgroundTaskKind, ToolCallEventData, ToolCallStatus, ToolGroupEntry, ToolGroupEntryProgress, ToolGroupStatus,
    ToolProgress, WorkflowAgentProgress, WorkflowPhaseProgress, WorkflowToolSummary,
};

/// Minimum gap between two progress emissions for one workflow.
///
/// A real capture refreshed roughly once a second; a long workflow scales
/// linearly, and every emission costs a WebSocket broadcast plus two DB upserts.
/// State changes bypass this (see [`WorkflowCard::take_emission`]), so the visible
/// beats — an agent appearing, finishing, a phase turning over — are never
/// delayed, only the cosmetic token/tool-count churn between them is.
const THROTTLE_MS: i64 = 500;

/// Longest `lastToolSummary` rendered before it is elided in the MIDDLE.
///
/// The frontend truncates a group row's description from the TAIL at 100 chars
/// (`normalizeToolGroup`), and these summaries are usually file paths — whose
/// informative part is the tail. Eliding the middle keeps both ends.
const SUMMARY_MAX: usize = 48;

/// How a workflow container ended. Mirrors the terminal `SubagentStatus` values,
/// projected onto the two different status vocabularies the wire uses.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CardStatus {
    Running,
    Completed,
    Errored,
    Cancelled,
}

impl CardStatus {
    /// Status vocabulary of the `tool_call` channel (lowercase on the wire).
    fn as_tool_call(self) -> ToolCallStatus {
        match self {
            Self::Running => ToolCallStatus::Running,
            Self::Completed => ToolCallStatus::Completed,
            Self::Errored => ToolCallStatus::Error,
            Self::Cancelled => ToolCallStatus::Canceled,
        }
    }
}

/// One workflow agent's accumulated display state.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct AgentEntry {
    pub label: Option<String>,
    pub phase_index: Option<u32>,
    pub phase_title: Option<String>,
    pub model: Option<String>,
    pub loop_state: Option<WorkflowLoopState>,
    pub tokens: Option<u64>,
    pub tool_calls: Option<u64>,
    pub last_tool_name: Option<String>,
    pub last_tool_summary: Option<String>,
    pub duration_ms: Option<u64>,
}

impl AgentEntry {
    fn is_done(&self) -> bool {
        matches!(self.loop_state, Some(WorkflowLoopState::Done))
    }

    /// Merge one detail event. Every field is optional and only overwrites when
    /// present: claude omits fields it has no update for, so a blind assignment
    /// would blank out values the previous frame established.
    fn merge(&mut self, d: AgentDetail) {
        macro_rules! set {
            ($($f:ident),+) => { $( if d.$f.is_some() { self.$f = d.$f; } )+ };
        }
        set!(
            label,
            phase_index,
            phase_title,
            model,
            loop_state,
            tokens,
            tool_calls,
            last_tool_name,
            last_tool_summary,
            duration_ms
        );
    }
}

/// The subset of `SessionEvent::SubagentDetail` this module consumes, so the
/// pump can hand over a plain value and keep this module free of event plumbing.
#[derive(Debug, Clone, Default)]
pub(crate) struct AgentDetail {
    pub label: Option<String>,
    pub phase_index: Option<u32>,
    pub phase_title: Option<String>,
    pub model: Option<String>,
    pub loop_state: Option<WorkflowLoopState>,
    pub tokens: Option<u64>,
    pub tool_calls: Option<u64>,
    pub last_tool_name: Option<String>,
    pub last_tool_summary: Option<String>,
    pub duration_ms: Option<u64>,
}

/// One rendered snapshot, ready for the wire.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Rendered {
    pub description: String,
    pub output: String,
    pub entries: Vec<ToolGroupEntry>,
    pub progress: Option<ToolProgress>,
}

/// What kind of background work this card tracks. All three arrive as the same
/// `task_started` shape, differing only in `task_type`:
///
/// - `local_workflow` → [`CardKind::Workflow`]: has a per-agent roster
///   (`workflow_progress[]`) to render.
/// - `local_bash` / `local_agent` → [`CardKind::BackgroundTask`]: no roster ever
///   arrives — the card is a single live row on the launching tool call. The
///   two differ only in the headline word ([`WorkflowCard::new_background`] says
///   "bg task", [`WorkflowCard::new_subagent`] says "subagent") so a Task
///   subagent is distinguishable from a background bash in the step list.
///
/// (verified: local_agent + linkage in
/// `claude_2.1.169_single_tool_turn.ndjson`; local_bash + linkage in
/// `claude_2.1.220_background_bash_turn.ndjson`; local_workflow in
/// `claude_2.1.176_workflow_multiagent_3parallel_1fail.ndjson`.)
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CardKind {
    Workflow,
    BackgroundTask,
}

/// Live ledger for ONE workflow container.
#[derive(Debug, Clone)]
pub(crate) struct WorkflowCard {
    kind: CardKind,
    /// Static headline prefix for a [`CardKind::BackgroundTask`] card, built at
    /// open from the launching call's own arguments (`description`/`command` for
    /// Bash, `description` for Task) plus the task id — the id is what the user
    /// quotes to ask the model to stop the task. Empty for workflow cards.
    bg_headline: String,
    /// Structured fields for the background task's `progress` payload.
    bg_task_id: Option<String>,
    bg_task_kind: Option<BackgroundTaskKind>,
    bg_description: Option<String>,
    /// The Workflow tool call's own id, so the emitted `tool_call` updates the
    /// card already on screen instead of adding a second one.
    call_id: String,
    /// Re-sent on every frame: the DB merge is a JSON merge-patch, so an absent
    /// `name` is fine but a stale one is not, and `stamp_tool_name`'s map is
    /// cleared at every turn settlement — a workflow outliving its turn cannot
    /// rely on it.
    tool_name: String,
    /// Likewise re-sent: `args` has no `skip_serializing_if`, so emitting it as
    /// null would DELETE the persisted arguments (merge-patch semantics).
    args: serde_json::Value,
    started_at_ms: i64,
    /// Declared up front on the first progress frame, so this is complete long
    /// before the agents are.
    phases: BTreeMap<u32, String>,
    /// Insertion-ordered: the first entry keys the persisted `tool_group` row, so
    /// the order must never change once established.
    agents: Vec<(String, AgentEntry)>,
    status: CardStatus,
    /// The agent this card last saw move — the headline names what is actually
    /// progressing rather than the first slot that happens to be unfinished.
    last_touched: Option<String>,
    last_render: Option<Rendered>,
    last_emit_ms: Option<i64>,
    /// Terminal detail for a background shell card (e.g. "exit 0" /
    /// "exit code 2" / "killed") appended to the rendered description when the
    /// card settles from an aionrs `background_task_update` event.
    bg_terminal_note: Option<String>,
    /// REQ-049 2a: structured sub-agent metadata for `new_subagent` cards,
    /// copied into the emitted `ToolProgress::BackgroundTask`.
    subagent_meta: Option<aionui_api_types::TurnActivitySubagent>,
}

impl WorkflowCard {
    pub fn new(call_id: String, tool_name: String, args: serde_json::Value, now_ms: i64) -> Self {
        Self {
            kind: CardKind::Workflow,
            bg_headline: String::new(),
            bg_task_id: None,
            bg_task_kind: None,
            bg_description: None,
            call_id,
            tool_name,
            args,
            started_at_ms: now_ms,
            phases: BTreeMap::new(),
            agents: Vec::new(),
            status: CardStatus::Running,
            last_touched: None,
            last_render: None,
            last_emit_ms: None,
            bg_terminal_note: None,
            subagent_meta: None,
        }
    }

    /// REQ-049 2a: attach/refresh the latest sub-agent metadata snapshot.
    pub fn set_subagent_meta(&mut self, meta: Option<aionui_api_types::TurnActivitySubagent>) {
        self.subagent_meta = meta.map(aionui_api_types::TurnActivitySubagent::normalized);
    }

    /// A rosterless background task (`local_bash`). `desc` is the launching
    /// call's own description of the work; `task_id` rides in the headline so
    /// the user can name the task when asking to stop it.
    ///
    /// `desc` is DROPPED when it merely repeats `tool_name`. The step row draws
    /// the name and the description side by side and dedupes only on exact
    /// equality, so once a backend derives its step label from the same argument
    /// the headline quotes — since #870 a claude Bash label IS that call's own
    /// `description` — keeping both printed the text twice: "Wait for instance
    /// readiness" + "Wait for instance readiness · bg task bdyspm202 · 00:09".
    /// Where the label is still a bare tool name, `desc` is the only thing
    /// saying what the task does, so it is kept.
    pub fn new_background(
        call_id: String,
        tool_name: String,
        args: serde_json::Value,
        task_id: &str,
        desc: Option<String>,
        now_ms: i64,
    ) -> Self {
        Self::new_task(
            call_id,
            tool_name,
            args,
            task_id,
            desc,
            now_ms,
            BackgroundTaskKind::BgTask,
        )
    }

    /// A Task subagent's card (`local_agent`, foreground or background — the
    /// wire declares both the same way). Identical to [`Self::new_background`]
    /// except the headline word: a subagent is delegated agent work, and
    /// labelling it "bg task" made it indistinguishable from a background bash
    /// in the step list (live 2026-08-19).
    pub fn new_subagent(
        call_id: String,
        tool_name: String,
        args: serde_json::Value,
        task_id: &str,
        desc: Option<String>,
        now_ms: i64,
    ) -> Self {
        Self::new_task(
            call_id,
            tool_name,
            args,
            task_id,
            desc,
            now_ms,
            BackgroundTaskKind::Subagent,
        )
    }

    fn new_task(
        call_id: String,
        tool_name: String,
        args: serde_json::Value,
        task_id: &str,
        desc: Option<String>,
        now_ms: i64,
        task_kind: BackgroundTaskKind,
    ) -> Self {
        let word = match task_kind {
            BackgroundTaskKind::BgTask => "bg task",
            BackgroundTaskKind::Subagent => "subagent",
        };
        let mut card = Self::new(call_id, tool_name, args, now_ms);
        card.kind = CardKind::BackgroundTask;
        card.bg_task_id = Some(task_id.to_owned());
        card.bg_task_kind = Some(task_kind);
        card.bg_description = desc
            .as_ref()
            .filter(|d| {
                let trimmed = d.trim();
                !trimmed.is_empty() && trimmed != card.tool_name.trim()
            })
            .cloned();
        card.bg_headline = match desc {
            Some(d) if d.trim() == card.tool_name.trim() => format!("{word} {task_id}"),
            Some(d) => format!("{} · {word} {task_id}", elide_middle(&d, SUMMARY_MAX)),
            None => format!("{word} {task_id}"),
        };
        card
    }

    pub fn is_background(&self) -> bool {
        self.kind == CardKind::BackgroundTask
    }

    pub fn call_id(&self) -> &str {
        &self.call_id
    }

    pub fn agent_count(&self) -> usize {
        self.agents.len()
    }

    pub fn elapsed_ms(&self, now_ms: i64) -> u64 {
        // Wall-clock, never the frame's own `usage.duration_ms`: that value goes
        // BACKWARDS at settlement (the container's terminal frame reports a
        // smaller elapsed than the progress frame before it), which would make the
        // card's timer tick backwards.
        now_ms.saturating_sub(self.started_at_ms).max(0) as u64
    }

    /// Record a phase declaration. Returns whether this changed anything.
    pub fn declare_phase(&mut self, index: u32, title: String) -> bool {
        self.phases.insert(index, title).is_none()
    }

    /// Merge one agent detail. Returns true when this is a STATE change (a new
    /// agent, or one reaching a new loop state) — those bypass throttling.
    pub fn upsert_agent(&mut self, r#ref: &str, detail: AgentDetail) -> bool {
        self.last_touched = Some(r#ref.to_owned());
        let incoming_state = detail.loop_state;
        match self.agents.iter_mut().find(|(k, _)| k == r#ref) {
            Some((_, entry)) => {
                let before = entry.loop_state;
                entry.merge(detail);
                before != entry.loop_state
            }
            None => {
                let mut entry = AgentEntry::default();
                entry.merge(detail);
                self.agents.push((r#ref.to_owned(), entry));
                let _ = incoming_state;
                true
            }
        }
    }

    /// Settle the container. Every still-running agent is forced to `Done`: the
    /// workflow is over, so leaving them mid-loop would strand their rows on a
    /// spinner with nothing left to ever clear it.
    pub fn settle(&mut self, status: CardStatus) {
        self.status = status;
        for (_, entry) in &mut self.agents {
            if !entry.is_done() {
                entry.loop_state = Some(WorkflowLoopState::Done);
            }
        }
    }

    /// Settle with a terminal note rendered at the end of a background card's
    /// description (exit code / killed). Used by the aionrs
    /// `background_task_update` terminal event path.
    pub fn settle_with_note(&mut self, status: CardStatus, note: Option<String>) {
        self.settle(status);
        if self.kind == CardKind::BackgroundTask
            && let Some(note) = note.filter(|note| !note.trim().is_empty())
        {
            self.bg_terminal_note = Some(note);
        }
    }

    /// Decide whether to emit now, and if so return the frames.
    ///
    /// `forced` covers state changes and settlement; otherwise an emission needs
    /// both a content change and the throttle window to have elapsed. Returns
    /// `None` when nothing should go out.
    pub fn take_emission(&mut self, now_ms: i64, forced: bool) -> Option<(ToolCallEventData, Vec<ToolGroupEntry>)> {
        // A WORKFLOW card with an empty roster renders to a contentless card;
        // wait for the first agent. A background task never has a roster — its
        // headline alone is the content, so it emits from the moment it opens.
        if self.kind == CardKind::Workflow && self.agents.is_empty() {
            return None;
        }
        let rendered = self.render(now_ms);
        let changed = self.last_render.as_ref() != Some(&rendered);
        let due = self
            .last_emit_ms
            .is_none_or(|last| now_ms.saturating_sub(last) >= THROTTLE_MS);
        if !(forced || changed && due) {
            return None;
        }
        let card = ToolCallEventData {
            image: None,
            call_id: self.call_id.clone(),
            name: self.tool_name.clone(),
            args: self.args.clone(),
            status: self.status.as_tool_call(),
            input: None,
            // A background card must NOT send output: the launching call's real
            // tool_result (e.g. the task-id text) is already persisted there, and
            // the DB merge-patch would clobber it with an empty tree.
            output: match self.kind {
                CardKind::Workflow => Some(rendered.output.clone()),
                CardKind::BackgroundTask => None,
            },
            description: Some(rendered.description.clone()),
            // Cards ride a MAIN-STREAM launching call; absent (not null) so the
            // merge-patch never touches attribution persisted by the call itself.
            parent_call_id: None,
            label: None,
            progress: rendered.progress.clone(),
            file_changes: None,
        };
        let entries = rendered.entries.clone();
        self.last_render = Some(rendered);
        self.last_emit_ms = Some(now_ms);
        Some((card, entries))
    }

    // ─────────────────────────── rendering ───────────────────────────
    // Pure functions of the ledger. The display format is expected to be tuned
    // against the real UI; keeping it all here means that tuning touches one
    // place and only these tests.

    fn render(&self, now_ms: i64) -> Rendered {
        if self.kind == CardKind::BackgroundTask {
            // One live row: headline + elapsed. No roster, no expandable tree.
            let elapsed_ms = self.elapsed_ms(now_ms);
            let mut description = format!("{} · {}", self.bg_headline, fmt_clock(elapsed_ms));
            if let Some(note) = &self.bg_terminal_note {
                description.push_str(" · ");
                description.push_str(note);
            }
            return Rendered {
                description,
                output: String::new(),
                entries: Vec::new(),
                progress: Some(ToolProgress::BackgroundTask {
                    task_kind: self.bg_task_kind.unwrap_or(BackgroundTaskKind::BgTask),
                    task_id: self.bg_task_id.clone().unwrap_or_default(),
                    description: self.bg_description.clone(),
                    elapsed_ms,
                    subagent: self
                        .subagent_meta
                        .clone()
                        .map(aionui_api_types::TurnActivitySubagent::normalized),
                    note: self.bg_terminal_note.clone(),
                }),
            };
        }
        Rendered {
            description: self.render_description(now_ms),
            output: self.render_output(),
            entries: self.render_entries(),
            progress: Some(self.render_progress(now_ms)),
        }
    }

    /// The structured projection of the same ledger data the legacy English
    /// `description`/`output` render from (REQ-035 Part 2, stage B).
    fn render_progress(&self, now_ms: i64) -> ToolProgress {
        let focus = self.focus_agent();
        let phase = focus.and_then(|agent| {
            let title = agent
                .phase_title
                .clone()
                .or_else(|| agent.phase_index.and_then(|i| self.phases.get(&i).cloned()))?;
            let (done, known) = self.phase_progress(agent.phase_index);
            Some(WorkflowPhaseProgress {
                index: agent.phase_index,
                title: Some(title),
                done,
                known,
            })
        });
        let agent_label = focus.and_then(|agent| agent.label.clone());
        let mut any_tokens = false;
        let mut total_tokens = 0u64;
        for (_, agent) in &self.agents {
            if let Some(t) = agent.tokens {
                any_tokens = true;
                total_tokens += t;
            }
        }
        let tokens = any_tokens.then_some(total_tokens);
        let phases: Vec<WorkflowPhaseProgress> = self
            .progress_phase_indices()
            .into_iter()
            .filter_map(|idx| {
                let title = self.phases.get(&idx).cloned().or_else(|| {
                    self.agents
                        .iter()
                        .find(|(_, a)| a.phase_index == Some(idx))
                        .and_then(|(_, a)| a.phase_title.clone())
                })?;
                let (done, known) = self.phase_progress(Some(idx));
                Some(WorkflowPhaseProgress {
                    index: Some(idx),
                    title: Some(title),
                    done,
                    known,
                })
            })
            .collect();
        ToolProgress::Workflow {
            phase,
            agent_label,
            agents_count: self.agents.len(),
            tokens,
            elapsed_ms: self.elapsed_ms(now_ms),
            phases,
            agents: self
                .agents
                .iter()
                .map(|(_, agent)| agent_progress(agent, self.resolved_phase_title(agent)))
                .collect(),
        }
    }

    fn focus_agent(&self) -> Option<&AgentEntry> {
        self.last_touched
            .as_ref()
            .and_then(|r| self.agents.iter().find(|(k, _)| k == r))
            .or_else(|| self.agents.last())
            .map(|(_, agent)| agent)
    }

    /// Declared phases plus phases referenced by agents that have a resolvable
    /// title, in ascending index order.
    fn progress_phase_indices(&self) -> Vec<u32> {
        let mut indices: BTreeSet<u32> = self.phases.keys().copied().collect();
        for (_, agent) in &self.agents {
            if let Some(idx) = agent.phase_index {
                indices.insert(idx);
            }
        }
        indices.into_iter().collect()
    }

    fn resolved_phase_title(&self, agent: &AgentEntry) -> Option<String> {
        agent
            .phase_title
            .clone()
            .or_else(|| agent.phase_index.and_then(|idx| self.phases.get(&idx).cloned()))
    }

    /// Always visible on the card's title row.
    fn render_description(&self, now_ms: i64) -> String {
        let focus = self.focus_agent();
        let mut parts: Vec<String> = Vec::new();
        if let Some(agent) = focus {
            if let Some(title) = self.resolved_phase_title(agent) {
                let (done, known) = self.phase_progress(agent.phase_index);
                parts.push(format!("{title} [{done}/{known}]"));
            }
            if let Some(label) = &agent.label {
                parts.push(label.clone());
            }
        }
        parts.push(format!("{} agents", self.agents.len()));
        let tokens: u64 = self.agents.iter().filter_map(|(_, a)| a.tokens).sum();
        parts.push(format!("{} tok", fmt_tokens(Some(tokens))));
        parts.push(fmt_clock(self.elapsed_ms(now_ms)));
        parts.join(" · ")
    }

    /// Shown when the card is expanded: the whole roster grouped by phase.
    fn render_output(&self) -> String {
        let mut by_phase: BTreeMap<Option<u32>, Vec<&AgentEntry>> = BTreeMap::new();
        for (_, agent) in &self.agents {
            by_phase.entry(agent.phase_index).or_default().push(agent);
        }
        let mut lines: Vec<String> = Vec::new();
        for (phase, agents) in &by_phase {
            if let Some(idx) = phase {
                let title = self
                    .phases
                    .get(idx)
                    .cloned()
                    .or_else(|| agents.first().and_then(|a| a.phase_title.clone()));
                if let Some(title) = title {
                    let (done, known) = self.phase_progress(Some(*idx));
                    lines.push(format!("Phase {idx}  {title}   [{done}/{known}]"));
                }
            }
            for agent in agents {
                lines.push(self.render_agent_line(agent));
            }
        }
        lines.join("\n")
    }

    fn render_agent_line(&self, agent: &AgentEntry) -> String {
        let mark = if agent.is_done() { "✔" } else { "⋯" };
        let label = agent.label.clone().unwrap_or_else(|| "?".into());
        let mut line = format!(
            "  {mark} {:<14} {:<10} {:>7} tok",
            label,
            short_model(agent.model.as_deref()),
            fmt_tokens(agent.tokens)
        );
        if let Some(tail) = self.render_agent_tail(agent) {
            line.push_str("   ");
            line.push_str(&tail);
        }
        line
    }

    /// The trailing "what is it doing" column, shared by both renderings.
    fn render_agent_tail(&self, agent: &AgentEntry) -> Option<String> {
        let mut bits: Vec<String> = Vec::new();
        if let Some(name) = &agent.last_tool_name {
            match &agent.last_tool_summary {
                Some(summary) => bits.push(format!("{name}: {}", elide_middle(summary, SUMMARY_MAX))),
                None => bits.push(name.clone()),
            }
        } else if let Some(n) = agent.tool_calls.filter(|n| *n > 0) {
            bits.push(format!("{n} tools"));
        }
        if let Some(ms) = agent.duration_ms {
            bits.push(format!("{:.1}s", ms as f64 / 1000.0));
        }
        if bits.is_empty() { None } else { Some(bits.join("   ")) }
    }

    /// One `tool_group` entry per agent, in stable insertion order.
    fn render_entries(&self) -> Vec<ToolGroupEntry> {
        self.agents
            .iter()
            .map(|(r#ref, agent)| {
                let mut bits: Vec<String> = Vec::new();
                if let Some(idx) = agent.phase_index {
                    let title = agent
                        .phase_title
                        .clone()
                        .or_else(|| self.phases.get(&idx).cloned())
                        .unwrap_or_default();
                    bits.push(format!("[P{idx} {title}]").replace(" ]", "]"));
                }
                bits.push(short_model(agent.model.as_deref()));
                bits.push(format!("{} tok", fmt_tokens(agent.tokens)));
                if let Some(n) = agent.tool_calls.filter(|n| *n > 0) {
                    bits.push(format!("{n} tools"));
                }
                if let Some(name) = &agent.last_tool_name {
                    match &agent.last_tool_summary {
                        Some(s) => bits.push(format!("{name}: {}", elide_middle(s, SUMMARY_MAX))),
                        None => bits.push(name.clone()),
                    }
                }
                if let Some(ms) = agent.duration_ms {
                    bits.push(format!("{:.1}s", ms as f64 / 1000.0));
                }
                let progress = ToolGroupEntryProgress {
                    label: agent.label.clone(),
                    model: agent.model.as_deref().map(|m| short_model(Some(m))),
                    done: agent.is_done(),
                    tokens: agent.tokens,
                    tool_calls: agent.tool_calls,
                    last_tool: last_tool(agent),
                    duration_ms: agent.duration_ms,
                    phase_index: agent.phase_index,
                    phase_title: self.resolved_phase_title(agent),
                };
                ToolGroupEntry {
                    // MUST be globally unique, not the bare roster key. The roster
                    // keys agents by `index` ("1", "2", …) — fine for dedup, fatal
                    // as a `call_id`: `persist_tool_group` uses the FIRST entry's
                    // call_id as `messages.id`, so a bare index collides with every
                    // other conversation's workflow ("UNIQUE constraint failed:
                    // messages.id", seen 77× in a live run — the agent rows then
                    // never persist and vanish on reload, while the live WebSocket
                    // still showed them, so only the DB layer noticed).
                    // The container's tool_use_id is globally unique, so prefixing
                    // with it is enough.
                    call_id: format!("{}:{}", self.call_id, r#ref),
                    name: agent.label.clone().unwrap_or_else(|| r#ref.clone()),
                    // start/progress → Executing, done → Success. There is NO
                    // agent-level failure signal: a workflow agent whose command
                    // exits non-zero still reports `done` (the failure lives in
                    // `resultPreview`, which is deliberately not surfaced). Only
                    // the container carries an error outcome.
                    status: if agent.is_done() {
                        ToolGroupStatus::Success
                    } else {
                        ToolGroupStatus::Executing
                    },
                    description: Some(bits.join(" · ")),
                    progress: Some(progress),
                    file_changes: None,
                }
            })
            .collect()
    }

    /// `(done, known)` for a phase. `known` is what has been DISPATCHED so far,
    /// not a static total — agents appear as the workflow dispatches them, so
    /// this denominator legitimately grows.
    fn phase_progress(&self, phase: Option<u32>) -> (usize, usize) {
        let members = self.agents.iter().filter(|(_, a)| a.phase_index == phase);
        let known = members.clone().count();
        let done = members.filter(|(_, a)| a.is_done()).count();
        (done, known)
    }
}

fn last_tool(agent: &AgentEntry) -> Option<WorkflowToolSummary> {
    agent.last_tool_name.as_ref().map(|name| WorkflowToolSummary {
        name: name.clone(),
        summary: agent.last_tool_summary.as_deref().map(|s| elide_middle(s, SUMMARY_MAX)),
    })
}

fn agent_progress(agent: &AgentEntry, phase_title: Option<String>) -> WorkflowAgentProgress {
    WorkflowAgentProgress {
        label: agent.label.clone(),
        model: agent.model.as_deref().map(|m| short_model(Some(m))),
        done: agent.is_done(),
        tokens: agent.tokens,
        tool_calls: agent.tool_calls,
        last_tool: last_tool(agent),
        duration_ms: agent.duration_ms,
        phase_index: agent.phase_index,
        phase_title,
    }
}

/// `global.anthropic.claude-opus-4-8` → `opus-4-8`.
fn short_model(model: Option<&str>) -> String {
    let Some(model) = model else { return "?".into() };
    model
        .rsplit('.')
        .next()
        .unwrap_or(model)
        .trim_start_matches("claude-")
        .to_owned()
}

fn fmt_tokens(tokens: Option<u64>) -> String {
    match tokens {
        None => "—".into(),
        Some(t) if t >= 1000 => format!("{:.1}k", t as f64 / 1000.0),
        Some(t) => t.to_string(),
    }
}

fn fmt_clock(ms: u64) -> String {
    let secs = ms / 1000;
    format!("{:02}:{:02}", secs / 60, secs % 60)
}

/// Elide the MIDDLE, keeping both ends. These strings are usually paths or shell
/// commands, where the tail carries as much meaning as the head — and the
/// frontend's own truncation already cuts the tail off.
fn elide_middle(s: &str, max: usize) -> String {
    let chars: Vec<char> = s.chars().collect();
    if chars.len() <= max {
        return s.to_owned();
    }
    let keep = max.saturating_sub(1) / 2;
    let head: String = chars[..keep].iter().collect();
    let tail: String = chars[chars.len() - keep..].iter().collect();
    format!("{head}…{tail}")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn detail(label: &str, state: WorkflowLoopState) -> AgentDetail {
        AgentDetail {
            label: Some(label.into()),
            phase_index: Some(1),
            phase_title: Some("Run".into()),
            model: Some("global.anthropic.claude-opus-4-8".into()),
            loop_state: Some(state),
            ..Default::default()
        }
    }

    fn card() -> WorkflowCard {
        WorkflowCard::new("toolu_wf".into(), "Workflow".into(), serde_json::json!({"x": 1}), 0)
    }

    #[test]
    fn entries_carry_the_full_roster_in_insertion_order() {
        // persist_tool_group replaces the whole row and keys it by the FIRST
        // entry, so a partial or reordered list corrupts the persisted group.
        let mut c = card();
        for (i, label) in ["run:A", "run:B", "run:C"].iter().enumerate() {
            c.upsert_agent(&(i + 1).to_string(), detail(label, WorkflowLoopState::Progress));
        }
        let (_, entries) = c.take_emission(10, true).expect("first emission");
        let names: Vec<&str> = entries.iter().map(|e| e.name.as_str()).collect();
        assert_eq!(names, vec!["run:A", "run:B", "run:C"], "full roster, stable order");
        // The first entry keys the persisted row, so its call_id must be globally
        // unique — a bare roster index would collide across conversations.
        assert_eq!(entries[0].call_id, "toolu_wf:1");
        assert!(
            entries.iter().all(|e| e.call_id.starts_with("toolu_wf:")),
            "every entry is namespaced by its container: {entries:?}"
        );
    }

    #[test]
    fn a_later_delta_updates_in_place_and_keeps_the_others() {
        let mut c = card();
        c.upsert_agent("1", detail("run:A", WorkflowLoopState::Progress));
        c.upsert_agent("2", detail("run:B", WorkflowLoopState::Progress));
        let _ = c.take_emission(10, true);
        // Only run:B moves; run:A must survive with its label intact.
        c.upsert_agent(
            "2",
            AgentDetail {
                tokens: Some(2000),
                ..Default::default()
            },
        );
        let (_, entries) = c.take_emission(1000, true).unwrap();
        assert_eq!(entries.len(), 2, "a single-agent delta must not drop the roster");
        assert_eq!(entries[0].name, "run:A");
        assert!(
            entries[1].description.as_deref().unwrap().contains("2.0k tok"),
            "the moved agent picked up its new tokens: {:?}",
            entries[1].description
        );
    }

    /// Two workflows (different conversations, different Workflow tool calls)
    /// must not produce colliding entry ids.
    ///
    /// `persist_tool_group` writes the FIRST entry's `call_id` straight into
    /// `messages.id`, which is globally unique. The roster keys agents by `index`,
    /// so emitting that bare key made every workflow's first row claim id "1" —
    /// the second conversation to run one then failed with "UNIQUE constraint
    /// failed: messages.id" and its agent rows never persisted (observed 77× in a
    /// live run; the live WebSocket still rendered them, so only the DB noticed).
    #[test]
    fn entry_ids_do_not_collide_across_workflows() {
        let mut a = WorkflowCard::new("toolu_aaa".into(), "Workflow".into(), serde_json::Value::Null, 0);
        let mut b = WorkflowCard::new("toolu_bbb".into(), "Workflow".into(), serde_json::Value::Null, 0);
        // Same roster keys on both — this is the norm, `index` restarts at 1 for
        // every workflow.
        a.upsert_agent("1", detail("run:A", WorkflowLoopState::Progress));
        b.upsert_agent("1", detail("run:A", WorkflowLoopState::Progress));

        let (_, ea) = a.take_emission(10, true).unwrap();
        let (_, eb) = b.take_emission(10, true).unwrap();
        assert_ne!(
            ea[0].call_id, eb[0].call_id,
            "two workflows must not claim the same messages.id"
        );
    }

    #[test]
    fn background_headline_does_not_repeat_the_step_label() {
        // The step row draws `name` then `description`, deduping only on EXACT
        // equality. Since #870 a claude Bash step's label IS that call's own
        // `description`, so a headline that also quoted it printed the text
        // twice: "Wait for instance readiness" + "Wait for instance readiness ·
        // bg task bdyspm202 · 00:09".
        let label = "Wait for instance readiness";
        let mut c = WorkflowCard::new_background(
            "toolu_bg".into(),
            label.into(),
            serde_json::json!({"command": "until grep -q READY log; do sleep 1; done", "description": label}),
            "bdyspm202",
            Some(label.to_string()),
            0,
        );
        let (f, _) = c.take_emission(9_000, true).expect("background cards open immediately");
        let description = f.description.as_deref().unwrap();

        assert!(
            !description.contains(label),
            "headline must not repeat the label the row already shows: {description:?}"
        );
        // It still has to say WHICH task, so the user can ask to stop it.
        assert!(
            description.contains("bg task bdyspm202"),
            "lost the task id: {description:?}"
        );
        assert!(description.ends_with("00:09"), "lost the clock: {description:?}");
    }

    /// A Task subagent's card must say "subagent", not "bg task" — with both
    /// labelled identically the step list could not distinguish delegated agent
    /// work from a background shell (live 2026-08-19: a foreground Task and a
    /// background bash rendered as the same "bg task <id> · clock" row).
    #[test]
    fn subagent_card_says_subagent_not_bg_task() {
        // Post-#870 shape: the Task call's step label IS its own description,
        // so the dedupe drops it from the headline and only the word + id stay.
        let label = "修复 AIONUI-151 桌面 401 恢复";
        let mut c = WorkflowCard::new_subagent(
            "toolu_task".into(),
            label.into(),
            serde_json::json!({"description": label, "subagent_type": "claude"}),
            "ae859b22dc5afbdca",
            Some(label.to_string()),
            0,
        );
        let (f, _) = c.take_emission(9_000, true).expect("task cards open immediately");
        let description = f.description.as_deref().unwrap();
        assert!(
            description.contains("subagent ae859b22dc5afbdca"),
            "headline must name the subagent and its id: {description:?}"
        );
        assert!(
            !description.contains("bg task"),
            "a subagent is not a bg task: {description:?}"
        );
        assert!(description.ends_with("00:09"), "lost the clock: {description:?}");
    }

    /// The other direction: where the label is still a BARE tool name, the desc
    /// is the only thing saying what the task does, so it must be kept.
    #[test]
    fn background_headline_keeps_a_desc_that_adds_information() {
        let mut c = WorkflowCard::new_background(
            "toolu_bg".into(),
            "Bash".into(),
            serde_json::Value::Null,
            "b7",
            Some("Sleep 15 seconds".into()),
            0,
        );
        let (f, _) = c.take_emission(0, true).unwrap();
        let description = f.description.as_deref().unwrap();
        assert!(
            description.contains("Sleep 15 seconds") && description.contains("bg task b7"),
            "a desc distinct from the label carries the only description of the work: {description:?}"
        );
    }

    #[test]
    fn clock_advance_alone_re_emits_a_background_card() {
        // A background task has no frames between task_started and its terminal,
        // so the pump's 1s tick is the only thing that moves the clock — and each
        // tick must also re-assert Running (the launching call's tool_result
        // repaints the row completed otherwise).
        let mut c = WorkflowCard::new_background(
            "toolu_bg".into(),
            "Bash".into(),
            serde_json::Value::Null,
            "b1",
            Some("sleep 30".into()),
            0,
        );
        let (f, entries) = c.take_emission(0, true).expect("opens immediately, roster or not");
        assert!(entries.is_empty());
        assert!(f.description.as_deref().unwrap().ends_with("00:00"));
        assert!(f.output.is_none(), "no output — it would clobber the task-id text");
        assert!(
            c.take_emission(300, false).is_none(),
            "same displayed second, inside throttle: nothing"
        );
        let (f2, _) = c.take_emission(1000, false).expect("a new displayed second re-emits");
        assert!(f2.description.as_deref().unwrap().ends_with("00:01"));
        assert_eq!(f2.status, ToolCallStatus::Running, "each tick re-asserts running");
    }

    #[test]
    fn done_agents_report_success_and_running_ones_execute() {
        let mut c = card();
        c.upsert_agent("1", detail("run:A", WorkflowLoopState::Done));
        c.upsert_agent("2", detail("run:B", WorkflowLoopState::Progress));
        let (_, entries) = c.take_emission(10, true).unwrap();
        assert_eq!(entries[0].status, ToolGroupStatus::Success);
        assert_eq!(entries[1].status, ToolGroupStatus::Executing);
    }

    #[test]
    fn settle_forces_every_agent_terminal() {
        // Otherwise a killed workflow strands its rows on a spinner forever —
        // and hasRunningToolMessages keeps the conversation indicator lit.
        let mut c = card();
        c.upsert_agent("1", detail("run:A", WorkflowLoopState::Progress));
        c.upsert_agent("2", detail("run:B", WorkflowLoopState::Progress));
        c.settle(CardStatus::Cancelled);
        let (card_frame, entries) = c.take_emission(10, true).unwrap();
        assert_eq!(card_frame.status, ToolCallStatus::Canceled);
        assert!(
            entries.iter().all(|e| e.status.is_terminal()),
            "no entry may stay Executing after settlement: {entries:?}"
        );
    }

    #[test]
    fn throttles_cosmetic_churn_but_never_a_state_change() {
        let mut c = card();
        c.upsert_agent("1", detail("run:A", WorkflowLoopState::Progress));
        assert!(c.take_emission(0, true).is_some(), "first emission goes out");

        // Same content, inside the window → nothing.
        assert!(c.take_emission(100, false).is_none());
        // Changed content but still inside the window → still nothing.
        c.upsert_agent(
            "1",
            AgentDetail {
                tokens: Some(10),
                ..Default::default()
            },
        );
        assert!(c.take_emission(200, false).is_none(), "throttled");
        // Past the window → goes out.
        c.upsert_agent(
            "1",
            AgentDetail {
                tokens: Some(20),
                ..Default::default()
            },
        );
        assert!(c.take_emission(THROTTLE_MS, false).is_some());

        // A state change ignores the window entirely.
        let forced = c.upsert_agent("1", detail("run:A", WorkflowLoopState::Done));
        assert!(forced, "reaching a new loop state is a state change");
        assert!(c.take_emission(THROTTLE_MS + 1, forced).is_some());
    }

    #[test]
    fn identical_content_is_not_re_emitted() {
        let mut c = card();
        c.upsert_agent("1", detail("run:A", WorkflowLoopState::Progress));
        let _ = c.take_emission(0, true);
        // Well past the throttle window, but nothing changed except the clock —
        // and the clock is part of the description, so it DOES change. Freeze it.
        assert!(
            c.take_emission(0, false).is_none(),
            "no content change at the same instant → no frame"
        );
    }

    #[test]
    fn empty_roster_emits_nothing() {
        let mut c = card();
        assert!(c.take_emission(10, true).is_none(), "a card with no agents is blank");
    }

    #[test]
    fn card_frame_always_carries_name_and_args() {
        // The DB merge is a JSON merge-patch: `args` has no skip_serializing_if,
        // so emitting null would DELETE the persisted arguments.
        let mut c = card();
        c.upsert_agent("1", detail("run:A", WorkflowLoopState::Progress));
        let (frame, _) = c.take_emission(10, true).unwrap();
        assert_eq!(frame.name, "Workflow");
        assert_eq!(frame.args, serde_json::json!({"x": 1}));
        assert!(frame.description.is_some());
        assert!(frame.output.is_some());
    }

    #[test]
    fn output_groups_agents_under_their_phase() {
        let mut c = card();
        c.declare_phase(1, "Run".into());
        c.declare_phase(2, "Summarize".into());
        c.upsert_agent("1", detail("run:A", WorkflowLoopState::Done));
        c.upsert_agent(
            "4",
            AgentDetail {
                label: Some("summarize:D".into()),
                phase_index: Some(2),
                phase_title: Some("Summarize".into()),
                loop_state: Some(WorkflowLoopState::Progress),
                ..Default::default()
            },
        );
        let (frame, _) = c.take_emission(10, true).unwrap();
        let out = frame.output.unwrap();
        assert!(out.contains("Phase 1  Run   [1/1]"), "got:\n{out}");
        assert!(out.contains("Phase 2  Summarize   [0/1]"), "got:\n{out}");
        assert!(out.find("run:A") < out.find("Phase 2"), "agents sit under their phase");
    }

    #[test]
    fn phase_denominator_grows_as_agents_are_dispatched() {
        // `workflow_progress[]` is a delta stream: later agents of a phase appear
        // only once dispatched, so [m/n] is progress-so-far, not a static total.
        let mut c = card();
        c.upsert_agent("1", detail("run:A", WorkflowLoopState::Done));
        assert_eq!(c.phase_progress(Some(1)), (1, 1));
        c.upsert_agent("2", detail("run:B", WorkflowLoopState::Progress));
        assert_eq!(c.phase_progress(Some(1)), (1, 2));
    }

    #[test]
    fn long_tool_summaries_are_elided_in_the_middle() {
        // The frontend cuts a row's description at 100 chars FROM THE TAIL, and
        // these are paths — so the tail must be preserved here.
        let long = "/private/tmp/claude-501/-private-tmp/8e57e34a-bc88-4d0c-a66f-deadbeefcafe/scratchpad/notes.md";
        let mut c = card();
        c.upsert_agent(
            "1",
            AgentDetail {
                label: Some("run:B".into()),
                last_tool_name: Some("Read".into()),
                last_tool_summary: Some(long.into()),
                ..Default::default()
            },
        );
        let (_, entries) = c.take_emission(10, true).unwrap();
        let desc = entries[0].description.clone().unwrap();
        assert!(desc.contains('…'), "must be elided: {desc}");
        assert!(desc.ends_with("notes.md"), "the tail must survive: {desc}");
        assert!(desc.chars().count() <= 100, "row must fit the frontend cap: {desc}");
    }

    #[test]
    fn model_ids_are_shortened() {
        assert_eq!(short_model(Some("global.anthropic.claude-opus-4-8")), "opus-4-8");
        assert_eq!(short_model(None), "?");
    }

    #[test]
    fn clock_and_tokens_format() {
        assert_eq!(fmt_clock(42_500), "00:42");
        assert_eq!(fmt_clock(125_000), "02:05");
        assert_eq!(fmt_tokens(Some(30_678)), "30.7k");
        assert_eq!(fmt_tokens(Some(842)), "842");
        assert_eq!(fmt_tokens(None), "—");
    }

    // ─────────────────────── REQ-035 Part 2 stage B: progress ───────────────────────

    #[test]
    fn background_progress_carries_raw_desc_and_elapsed_ms() {
        // Longer than SUMMARY_MAX: legacy headline elides it, progress keeps the
        // model-authored text verbatim.
        let desc = "Wait for instance readiness while the integration suite runs its migrations";
        let mut c = WorkflowCard::new_background(
            "toolu_bg".into(),
            "Bash".into(),
            serde_json::Value::Null,
            "b7",
            Some(desc.into()),
            1_000,
        );
        let (f, entries) = c.take_emission(10_000, true).unwrap();
        assert!(entries.is_empty(), "background cards have no roster");
        let v = serde_json::to_value(&f).unwrap();
        assert_eq!(
            v["progress"],
            serde_json::json!({
                "kind": "background_task",
                "task_kind": "bg_task",
                "task_id": "b7",
                "description": desc,
                "elapsed_ms": 9_000,
            })
        );
        // Legacy English fields are untouched (same data source, additive only).
        let legacy = f.description.as_deref().unwrap();
        assert!(legacy.contains("bg task b7"), "legacy: {legacy}");
        assert!(legacy.ends_with("00:09"), "legacy: {legacy}");
        assert!(legacy.contains('…'), "legacy headline still elides: {legacy}");
    }

    // BUG-210: the terminal note mirrors into progress.note so the classic view
    // (which re-derives its text from progress) keeps it; running frames stay
    // byte-identical (None omitted).
    #[test]
    fn background_progress_carries_terminal_note_only_after_settle() {
        let mut c = WorkflowCard::new_background(
            "toolu_bg".into(),
            "Bash".into(),
            serde_json::Value::Null,
            "b0000001",
            Some("sleep 30".into()),
            1_000,
        );
        let (running, _) = c.take_emission(2_000, true).unwrap();
        let v = serde_json::to_value(&running).unwrap();
        assert!(
            v["progress"].get("note").is_none(),
            "running frame must not emit note: {v}"
        );

        for (status, note, expected) in [
            (CardStatus::Completed, Some("exit 0"), "exit 0"),
            (CardStatus::Errored, Some("exit code 2"), "exit code 2"),
            (CardStatus::Cancelled, Some("killed"), "killed"),
        ] {
            let mut c = WorkflowCard::new_background(
                "toolu_bg".into(),
                "Bash".into(),
                serde_json::Value::Null,
                "b0000001",
                Some("sleep 30".into()),
                1_000,
            );
            c.settle_with_note(status, note.map(str::to_string));
            let (frame, _) = c.take_emission(5_000, true).unwrap();
            let v = serde_json::to_value(&frame).unwrap();
            assert_eq!(v["progress"]["note"], expected, "{status:?}");
            let legacy = frame.description.as_deref().unwrap();
            assert!(legacy.ends_with(expected), "{status:?}: {legacy}");
            assert_eq!(legacy.matches(expected).count(), 1, "note appears once: {legacy}");
        }

        let mut c = WorkflowCard::new_background(
            "toolu_bg".into(),
            "Bash".into(),
            serde_json::Value::Null,
            "b0000001",
            None,
            1_000,
        );
        c.settle_with_note(CardStatus::Completed, None);
        let (frame, _) = c.take_emission(2_000, true).unwrap();
        let v = serde_json::to_value(&frame).unwrap();
        assert!(v["progress"].get("note").is_none(), "no note means no key: {v}");
    }

    #[test]
    fn background_progress_omits_description_when_it_duplicates_the_label_or_is_empty() {
        for (tool_name, desc) in [
            ("Wait for readiness", Some("Wait for readiness")),
            ("Wait for readiness", Some("  Wait for readiness  ")),
            ("Bash", Some("   ")),
            ("Bash", None),
        ] {
            let mut c = WorkflowCard::new_background(
                "toolu_bg".into(),
                tool_name.into(),
                serde_json::Value::Null,
                "b1",
                desc.map(str::to_string),
                0,
            );
            let (f, _) = c.take_emission(1_000, true).unwrap();
            let v = serde_json::to_value(&f).unwrap();
            assert!(
                v["progress"].get("description").is_none(),
                "desc={desc:?} tool={tool_name:?} must not repeat the label: {v}"
            );
            let text = serde_json::to_string(&f).unwrap();
            assert!(!text.contains(":null"), "no null fields on the wire: {text}");
        }
    }

    #[test]
    fn subagent_progress_reports_subagent_task_kind() {
        let mut c = WorkflowCard::new_subagent(
            "toolu_task".into(),
            "Task".into(),
            serde_json::Value::Null,
            "ae859b22dc5afbdca",
            Some("修复 AIONUI-151".into()),
            500,
        );
        let (f, _) = c.take_emission(2_500, true).unwrap();
        let v = serde_json::to_value(&f).unwrap();
        assert_eq!(
            v["progress"],
            serde_json::json!({
                "kind": "background_task",
                "task_kind": "subagent",
                "task_id": "ae859b22dc5afbdca",
                "description": "修复 AIONUI-151",
                "elapsed_ms": 2_000,
            })
        );
    }

    #[test]
    fn workflow_progress_carries_structured_roster_phases_and_entries() {
        let long = "/private/tmp/claude-501/-private-tmp/8e57e34a-bc88-4d0c-a66f-deadbeefcafe/scratchpad/notes.md";
        let mut c = card();
        c.declare_phase(1, "Run".into());
        c.declare_phase(2, "Summarize".into());
        c.declare_phase(3, "Unused".into());
        c.upsert_agent(
            "1",
            AgentDetail {
                label: Some("run:A".into()),
                phase_index: Some(1),
                phase_title: None, // resolved from the declared phase
                model: Some("global.anthropic.claude-opus-4-8".into()),
                loop_state: Some(WorkflowLoopState::Done),
                tokens: Some(12_000),
                tool_calls: Some(3),
                last_tool_name: Some("Read".into()),
                last_tool_summary: Some(long.into()),
                duration_ms: Some(1_234),
            },
        );
        c.upsert_agent(
            "2",
            AgentDetail {
                label: Some("summarize:B".into()),
                phase_index: Some(2),
                phase_title: Some("Summarize".into()),
                model: Some("claude-sonnet-4-5".into()),
                loop_state: Some(WorkflowLoopState::Progress),
                tokens: Some(3_000),
                tool_calls: Some(1),
                last_tool_name: Some("Write".into()),
                last_tool_summary: None,
                ..Default::default()
            },
        );
        let (f, entries) = c.take_emission(9_000, true).unwrap();
        let v = serde_json::to_value(&f).unwrap();
        let p = &v["progress"];
        assert_eq!(p["kind"], "workflow");
        assert_eq!(p["agents_count"], 2);
        assert_eq!(p["tokens"], 15_000, "sum of every agent's reported tokens");
        assert_eq!(p["elapsed_ms"], 9_000);
        // Focus is the last touched agent (summarize:B), phase resolved from its title.
        assert_eq!(p["agent_label"], "summarize:B");
        assert_eq!(
            p["phase"],
            serde_json::json!({"index": 2, "title": "Summarize", "done": 0, "known": 1})
        );
        assert_eq!(
            p["phases"],
            serde_json::json!([
                {"index": 1, "title": "Run", "done": 1, "known": 1},
                {"index": 2, "title": "Summarize", "done": 0, "known": 1},
                {"index": 3, "title": "Unused", "done": 0, "known": 0},
            ])
        );
        assert_eq!(
            p["agents"],
            serde_json::json!([
                {
                    "label": "run:A",
                    "model": "opus-4-8",
                    "done": true,
                    "tokens": 12_000,
                    "tool_calls": 3,
                    "last_tool": {"name": "Read", "summary": elide_middle(long, SUMMARY_MAX)},
                    "duration_ms": 1_234,
                    "phase_index": 1,
                    "phase_title": "Run",
                },
                {
                    "label": "summarize:B",
                    "model": "sonnet-4-5",
                    "done": false,
                    "tokens": 3_000,
                    "tool_calls": 1,
                    "last_tool": {"name": "Write"},
                    "phase_index": 2,
                    "phase_title": "Summarize",
                },
            ])
        );
        // Legacy fields still render byte-for-byte as before.
        assert_eq!(f.name, "Workflow");
        assert!(
            f.description
                .as_deref()
                .unwrap()
                .starts_with("Summarize [0/1] · summarize:B")
        );
        assert!(f.output.as_deref().unwrap().contains("Phase 1  Run   [1/1]"));

        // tool_group entries carry the same structured roster plus phase fields.
        let e0 = serde_json::to_value(&entries[0]).unwrap();
        assert_eq!(
            e0["progress"],
            serde_json::json!({
                "label": "run:A",
                "model": "opus-4-8",
                "done": true,
                "tokens": 12_000,
                "tool_calls": 3,
                "last_tool": {"name": "Read", "summary": elide_middle(long, SUMMARY_MAX)},
                "duration_ms": 1_234,
                "phase_index": 1,
                "phase_title": "Run",
            })
        );
        assert_eq!(entries[0].name, "run:A", "legacy entry name unchanged");
        let e1 = serde_json::to_value(&entries[1]).unwrap();
        assert_eq!(e1["progress"]["phase_index"], 2);
        assert_eq!(e1["progress"]["phase_title"], "Summarize");
        assert!(e1["progress"].get("duration_ms").is_none());
        let text = serde_json::to_string(&entries).unwrap();
        assert!(!text.contains(":null"), "entries never serialize null: {text}");
    }

    #[test]
    fn workflow_progress_omits_absent_tokens_phase_and_agent_fields() {
        let mut c = card();
        c.upsert_agent(
            "1",
            AgentDetail {
                loop_state: Some(WorkflowLoopState::Progress),
                ..Default::default()
            },
        );
        let (f, entries) = c.take_emission(1_500, true).unwrap();
        let v = serde_json::to_value(&f).unwrap();
        let p = &v["progress"];
        assert_eq!(p["kind"], "workflow");
        assert_eq!(p["agents_count"], 1);
        assert_eq!(p["elapsed_ms"], 1_500);
        assert!(p.get("phase").is_none(), "no phase title → phase omitted: {p}");
        assert!(p.get("agent_label").is_none(), "no label → omitted: {p}");
        assert!(p.get("tokens").is_none(), "no agent tokens → omitted: {p}");
        assert_eq!(p["phases"], serde_json::json!([]));
        assert_eq!(p["agents"], serde_json::json!([{"done": false}]));
        // Legacy still prints its own fallbacks (0 tok / ? model).
        let legacy = f.description.as_deref().unwrap();
        assert!(legacy.contains("1 agents"), "legacy: {legacy}");
        assert!(legacy.contains("0 tok"), "legacy: {legacy}");
        assert_eq!(
            entries[0].description.as_deref().unwrap(),
            "? · — tok",
            "legacy entry rendering unchanged"
        );
        let e = serde_json::to_value(&entries[0]).unwrap();
        assert_eq!(e["progress"], serde_json::json!({"done": false}));
        let text = serde_json::to_string(&f).unwrap();
        assert!(!text.contains(":null"), "no null fields on the wire: {text}");
    }

    /// REQ-035 low item 4: a focus agent with `phase_title` but no
    /// `phase_index` must not fabricate `index: 0`; the optional index is
    /// omitted while the title/progress still render.
    #[test]
    fn focus_phase_without_index_omits_index_instead_of_fabricating_zero() {
        let mut c = card();
        c.upsert_agent(
            "1",
            AgentDetail {
                label: Some("adhoc:A".into()),
                phase_index: None,
                phase_title: Some("Adhoc".into()),
                loop_state: Some(WorkflowLoopState::Progress),
                ..Default::default()
            },
        );
        let (f, entries) = c.take_emission(2_000, true).unwrap();
        let v = serde_json::to_value(&f).unwrap();
        let phase = &v["progress"]["phase"];
        assert_eq!(phase["title"], "Adhoc");
        assert!(phase.get("index").is_none(), "no fabricated index 0: {phase}");
        assert_eq!(phase["done"], 0);
        assert_eq!(phase["known"], 1);

        let entry = serde_json::to_value(&entries[0]).unwrap();
        assert_eq!(entry["progress"]["phase_title"], "Adhoc");
        assert!(entry["progress"].get("phase_index").is_none());
        let text = serde_json::to_string(&f).unwrap();
        assert!(!text.contains(":null"), "no null fields on the wire: {text}");
    }

    #[test]
    fn progress_keeps_full_roster_on_settlement() {
        let mut c = card();
        let with_tools = |label: &str, state| AgentDetail {
            label: Some(label.into()),
            phase_index: Some(1),
            phase_title: Some("Run".into()),
            model: Some("global.anthropic.claude-opus-4-8".into()),
            loop_state: Some(state),
            tokens: Some(8_600),
            tool_calls: Some(1),
            last_tool_name: Some("Bash".into()),
            last_tool_summary: Some("sleep 8".into()),
            duration_ms: None,
        };
        c.upsert_agent("1", with_tools("run:A", WorkflowLoopState::Progress));
        c.upsert_agent("2", with_tools("run:B", WorkflowLoopState::Progress));
        c.settle(CardStatus::Errored);
        let (f, entries) = c.take_emission(5_000, true).unwrap();
        let v = serde_json::to_value(&f).unwrap();
        let p = &v["progress"];
        assert_eq!(p["kind"], "workflow");
        assert_eq!(p["agents_count"], 2);
        assert!(
            p["agents"].as_array().unwrap().iter().all(|a| a["done"] == true),
            "settled agents are reported done: {p}"
        );
        assert_eq!(p["tokens"], 17_200);
        assert_eq!(p["agents"][0]["tokens"], 8_600);
        assert_eq!(
            p["agents"][0]["last_tool"],
            serde_json::json!({"name": "Bash", "summary": "sleep 8"})
        );
        assert!(entries[0].progress.as_ref().unwrap().done);
        assert!(entries.iter().all(|e| e.progress.is_some()));
    }
}
