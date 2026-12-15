//! Context-compaction policy (REQ-021 / REQ-023).
//!
//! Long conversations periodically degrade because the model's chunked KV cache
//! develops blind spots; compacting the context is the only client-side relief.
//! The model, not the client, decides WHEN: once occupancy passes a soft
//! threshold, the client asks the model — in its own invisible turn — whether
//! this is a good moment, and the model answers `[COMPACT_NOW]` or
//! `NO_COMPACT`. The client re-asks after every terminal once occupancy is at or
//! above the soft threshold; a configurable growth step (0, the default, means
//! "every terminal") can throttle that, and a hard threshold is the backstop for
//! a model that never cooperates.
//!
//! Pure policy only — the pump owns the wiring (usage latch, invisible turn,
//! stream filtering, post-terminal dispatch), which keeps every rule here
//! unit-testable.

use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU8, Ordering};

/// Default occupancy (%) at which proactive consultation starts.
pub const COMPACT_PROMPT_PERCENT: u8 = 60;

/// Usage (%) at or above which compaction is forced without waiting for the
/// model's marker. Backstop only: it costs a possibly-premature compaction.
pub const COMPACT_FORCE_PERCENT: u8 = 75;

/// The exact token the model is asked to emit for "yes". Stripped before it can
/// reach the user, so it is a private contract between the prompt and this
/// filter.
pub const COMPACT_MARKER: &str = "[COMPACT_NOW]";

/// The exact token the model is asked to emit for "not now".
pub const NO_COMPACT_MARKER: &str = "NO_COMPACT";

/// Hard ceiling for the invisible consultation turn. A model that does not
/// answer within this window is treated as NO_COMPACT and its turn is
/// cancelled: the evaluation must never hold the session indefinitely.
pub const COMPACT_CONSULT_TIMEOUT_SECS: u64 = 60;

/// Prompt for the invisible consultation turn. It asks for exactly one marker
/// line and forbids tool use (the turn has no user behind it to answer
/// permission cards).
pub const CLEAR_MARKER: &str = "[CLEAR_NOW]";

pub const COMPACT_CONSULT_PROMPT: &str = "Context compaction check. Reply with exactly one line and nothing else: \
[COMPACT_NOW] if this is a good moment to compact this conversation, or NO_COMPACT if it is not. \
Do not call any tools. Do not explain your answer.";

/// REQ-034: prompt for an invisible consultation turn. `offer_clear=false`
/// returns [`COMPACT_CONSULT_PROMPT`] byte-for-byte (ordinary sessions keep
/// the old prompt); `offer_clear=true` adds the current occupancy and the
/// three-way choice for non-lead ACP team members.
pub fn consult_prompt(percent: Option<u8>, offer_clear: bool) -> String {
    if !offer_clear {
        return COMPACT_CONSULT_PROMPT.to_owned();
    }
    let occupancy = percent
        .map(|value| format!("{value}%"))
        .unwrap_or_else(|| "unknown".to_owned());
    format!(
        "Context compaction check. Current context occupancy is {occupancy}. Reply with exactly one line and nothing else: \
[CLEAR_NOW] if the current task is finished or there are no unfinished subtasks or pending follow-up, and this context is unlikely to be reused soon (prefer this for an idle team member session), \
[COMPACT_NOW] only if you are in the middle of an active task or expect to continue the same work in this context soon, \
or NO_COMPACT if you are not sure. \
Do not call any tools. Do not explain your answer."
    )
}

/// Compile-time sanity: the soft threshold must stay below the hard one.
const _: () = assert!(COMPACT_PROMPT_PERCENT < COMPACT_FORCE_PERCENT);

/// Proactive-consultation settings (REQ-023).
///
/// Read from the environment once per session. Missing or malformed values fall
/// back to the defaults; the switch defaults to enabled because consultation
/// replaces the old always-on trailing hint.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConsultConfig {
    pub enabled: bool,
    pub start_percent: u8,
    /// Minimum growth (percentage points) since the last ask before re-asking.
    /// `0` (the default) asks after every terminal once `start_percent` is met.
    pub step_percent: u8,
    /// Seconds the invisible evaluation turn may take before it is cancelled
    /// and treated as NO_COMPACT.
    pub timeout_secs: u64,
}

impl Default for ConsultConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            start_percent: COMPACT_PROMPT_PERCENT,
            step_percent: 0,
            timeout_secs: COMPACT_CONSULT_TIMEOUT_SECS,
        }
    }
}

impl ConsultConfig {
    /// `AIONUI_COMPACT_CONSULT_ENABLED` / `..._START_PERCENT` /
    /// `..._STEP_PERCENT` / `..._TIMEOUT_SECS`
    pub fn from_env() -> Self {
        Self::from_values(
            std::env::var("AIONUI_COMPACT_CONSULT_ENABLED").ok().as_deref(),
            std::env::var("AIONUI_COMPACT_CONSULT_START_PERCENT").ok().as_deref(),
            std::env::var("AIONUI_COMPACT_CONSULT_STEP_PERCENT").ok().as_deref(),
            std::env::var("AIONUI_COMPACT_CONSULT_TIMEOUT_SECS").ok().as_deref(),
        )
    }

    /// Pure parser behind [`Self::from_env`] (also the unit-test seam).
    pub fn from_values(
        enabled: Option<&str>,
        start_percent: Option<&str>,
        step_percent: Option<&str>,
        timeout_secs: Option<&str>,
    ) -> Self {
        let defaults = Self::default();
        let enabled = match enabled.map(str::trim).map(str::to_ascii_lowercase).as_deref() {
            None | Some("") => defaults.enabled,
            Some("1" | "true" | "yes" | "on") => true,
            Some("0" | "false" | "no" | "off") => false,
            Some(_) => defaults.enabled,
        };
        let start_percent = start_percent
            .and_then(|value| value.trim().parse::<u8>().ok())
            .filter(|value| (1..=100).contains(value))
            .unwrap_or(defaults.start_percent);
        let step_percent = step_percent
            .and_then(|value| value.trim().parse::<u8>().ok())
            .unwrap_or(defaults.step_percent);
        let timeout_secs = timeout_secs
            .and_then(|value| value.trim().parse::<u64>().ok())
            .filter(|value| *value >= 1)
            .unwrap_or(defaults.timeout_secs);
        Self {
            enabled,
            start_percent,
            step_percent,
            timeout_secs,
        }
    }

    /// Whether this terminal should start an invisible consultation turn.
    ///
    /// All of the following must hold:
    /// 1. consultation is enabled and no compaction/consultation is in flight;
    /// 2. the latest occupancy is at/above `start_percent`;
    /// 3. no user message arrived during the turn (`user_queued`);
    /// 4. either the growth step is `0` (ask every terminal) or occupancy has
    ///    grown by at least `step_percent` since the last ask.
    pub fn should_consult(
        &self,
        percent: Option<u8>,
        last_asked_percent: Option<u8>,
        user_queued: bool,
        busy: bool,
    ) -> bool {
        self.consult_skip_reason(percent, last_asked_percent, user_queued, busy)
            .is_none()
    }

    /// Why [`Self::should_consult`] returned `false`, or `None` when it returns
    /// `true`. The checks are the same ones, in the same order, so the two can
    /// never disagree; the reason exists only for the production skip log
    /// (P5-240: the skip path used to be silent).
    pub fn consult_skip_reason(
        &self,
        percent: Option<u8>,
        last_asked_percent: Option<u8>,
        user_queued: bool,
        busy: bool,
    ) -> Option<&'static str> {
        if !self.enabled {
            return Some("consult_disabled");
        }
        if busy {
            return Some("compaction_or_consult_in_flight");
        }
        if user_queued {
            return Some("pending_user_message");
        }
        let Some(percent) = percent else {
            return Some("no_usage_reading");
        };
        if percent < self.start_percent {
            return Some("below_start_percent");
        }
        if self.step_percent == 0 {
            // 0 = ask on every terminal; `last_asked_percent` is log-only.
            return None;
        }
        match last_asked_percent {
            None => None,
            Some(last) if percent.saturating_sub(last) < self.step_percent => Some("below_growth_step"),
            Some(_) => None,
        }
    }
}

/// Whether a consultation reply says "not now". Only a standalone
/// `NO_COMPACT` line counts, mirroring the marker filter's standalone rule.
pub fn answers_no_compact(text: &str) -> bool {
    text.lines().any(|line| line.trim() == NO_COMPACT_MARKER)
}

/// Whether a consultation reply carries a standalone [`COMPACT_MARKER`] line.
///
/// BUG-042: the streaming filter is not the only carrier. The model's answer can
/// arrive only on the terminal `result` frame (or in text the filter never saw
/// because the turn ended without a trailing newline); the resolver must accept
/// the same standalone-line rule there.
pub fn answers_compact_now(text: &str) -> bool {
    text.lines().any(|line| line.trim() == COMPACT_MARKER)
}

/// Whether a consultation reply carries a standalone [`CLEAR_MARKER`] line.
pub fn answers_clear_now(text: &str) -> bool {
    text.lines().any(|line| line.trim() == CLEAR_MARKER)
}

/// Rounded percentage, or `None` when the window is unknown/zero (a zero window
/// must never read as "0% — safe").
pub fn usage_percent(used: u64, window: u64) -> Option<u8> {
    if window == 0 {
        return None;
    }
    let pct = (used as f64 * 100.0 / window as f64).round();
    Some(pct.clamp(0.0, 100.0) as u8)
}

/// Whether compaction must be forced regardless of the model's cooperation.
///
/// `already_compacted` suppresses the force path after ONE successful
/// compaction: the post-compaction reading can still sit above the hard
/// threshold (the system prompt alone is ~25k), and re-forcing every turn would
/// loop.
pub fn should_force(percent: Option<u8>, already_compacted: bool) -> bool {
    !already_compacted && percent.is_some_and(|p| p >= COMPACT_FORCE_PERCENT)
}

/// Streaming filter that removes a STANDALONE [`COMPACT_MARKER`] line from model
/// output and records that the model asked to compact.
///
/// Only a line whose trimmed content is exactly the marker counts. A marker
/// quoted inside prose (e.g. a reply explaining this feature) must not trigger
/// a compaction — that misfired in production when the token was discussed.
///
/// The model streams in arbitrary chunks, so a candidate marker can be split
/// across frames (`"[COMP"`, `"ACT_NOW]"`). A tail that is a proper prefix of
/// the marker is held back until the next chunk proves or disproves it;
/// `finish()` releases whatever is still held when the turn ends.
#[derive(Debug)]
pub struct CompactMarkerFilter {
    /// Held text at a line start: leading whitespace and/or a partial marker.
    pending: String,
    /// Nothing but whitespace has been seen since the last newline.
    at_line_start: bool,
    /// Sticky for the turn: set once a standalone `[COMPACT_NOW]` was consumed.
    pub requested: bool,
    /// Sticky for the turn: set once a standalone `[CLEAR_NOW]` was consumed.
    pub clear_requested: bool,
}

impl Default for CompactMarkerFilter {
    fn default() -> Self {
        Self::new()
    }
}

impl CompactMarkerFilter {
    pub fn new() -> Self {
        Self {
            pending: String::new(),
            at_line_start: true,
            requested: false,
            clear_requested: false,
        }
    }

    /// Feed one text chunk; returns the text safe to forward to the user.
    pub fn filter(&mut self, chunk: &str) -> String {
        self.pending.push_str(chunk);
        self.drain(false)
    }

    /// Release the held tail at the end of a turn.
    ///
    /// A marker that ended the turn without a trailing newline still counts as
    /// standalone (`"[COMPACT_NOW]"` then EOF).
    pub fn finish(&mut self) -> String {
        self.drain(true)
    }

    /// Emit everything that is decidable. `final_chunk` treats end-of-input as a
    /// line terminator.
    fn drain(&mut self, final_chunk: bool) -> String {
        let mut out = String::new();
        loop {
            if !self.at_line_start {
                // Mid-line: nothing can be a standalone marker; emit in bulk and
                // look for the next newline.
                match self.pending.find('\n') {
                    Some(pos) => {
                        out.push_str(&self.pending[..=pos]);
                        self.pending.drain(..=pos);
                        // The newline ended the line: the next chunk starts fresh.
                        self.at_line_start = true;
                    }
                    None => {
                        out.push_str(&self.pending);
                        self.pending.clear();
                        return out;
                    }
                }
                continue;
            }

            // At a line start: only whitespace may precede a marker.
            let ws_len = self
                .pending
                .char_indices()
                .find(|(_, c)| !c.is_whitespace() || *c == '\n')
                .map(|(i, _)| i)
                .unwrap_or(self.pending.len());
            let rest = &self.pending[ws_len..];
            if rest.is_empty() {
                if final_chunk {
                    out.push_str(&self.pending);
                    self.pending.clear();
                }
                return out;
            }
            if rest.starts_with('\n') {
                // Blank line: emit it (leading whitespace included).
                out.push_str(&self.pending[..ws_len + 1]);
                self.pending.drain(..ws_len + 1);
                continue;
            }
            if !rest.starts_with('[') {
                // Ordinary line: emit the leading whitespace and leave the rest
                // to the mid-line path.
                out.push_str(&self.pending[..ws_len]);
                self.pending.drain(..ws_len);
                self.at_line_start = false;
                continue;
            }
            // A line that starts with '[' may be a marker. `[COMPACT_NOW]` and
            // `[CLEAR_NOW]` share the `[C` prefix, so hold an undecided prefix
            // until it can be one of them (or is disproved).
            let marker: Option<(&'static str, bool)> = if rest.starts_with(COMPACT_MARKER) {
                Some((COMPACT_MARKER, true))
            } else if rest.starts_with(CLEAR_MARKER) {
                Some((CLEAR_MARKER, false))
            } else {
                None
            };
            let Some((matched_marker, is_compact)) = marker else {
                if !final_chunk && (COMPACT_MARKER.starts_with(rest) || CLEAR_MARKER.starts_with(rest)) {
                    return out; // undecided prefix; wait for more
                }
                out.push_str(&self.pending[..ws_len]);
                self.pending.drain(..ws_len);
                self.at_line_start = false;
                continue;
            };
            // Full marker at line start: standalone only if the rest of the line
            // is whitespace (or the turn ended).
            let after = &rest[matched_marker.len()..];
            // Trailing spaces/tabs may pad the line, but a newline TERMINATES it —
            // it must stay in `remainder` so "marker then newline" is decidable.
            let trailing_ws = after.len() - after.trim_start_matches([' ', '\t']).len();
            let remainder = &after[trailing_ws..];
            if remainder.is_empty() && !final_chunk {
                return out; // need to know whether the line continues
            }
            if remainder.is_empty() {
                // EOF right after the marker: standalone.
                self.pending.clear();
                self.at_line_start = true;
                if is_compact {
                    self.requested = true;
                } else {
                    self.clear_requested = true;
                }
                return out;
            }
            if remainder.starts_with('\n') {
                // Standalone marker line: suppress marker, trailing whitespace
                // and its newline.
                self.pending.drain(..ws_len + matched_marker.len() + trailing_ws + 1);
                self.at_line_start = true;
                if is_compact {
                    self.requested = true;
                } else {
                    self.clear_requested = true;
                }
                continue;
            }
            // Inline use (e.g. "use [COMPACT_NOW] here"): ordinary text.
            out.push_str(&self.pending[..ws_len]);
            self.pending.drain(..ws_len);
            self.at_line_start = false;
        }
    }
}

/// Result of feeding one usage reading into [`UsageLatch::record_usage`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UsageLatchUpdate {
    /// False when the reading was ignored (zero tokens or zero/unknown window).
    pub accepted: bool,
    /// Percentage measured from this reading, or `None` when ignored.
    pub percent: Option<u8>,
    /// True when a reading below the force threshold re-armed the force latch
    /// and settled the pending-compaction markers.
    pub compact_effect_settled: bool,
}

/// Shared usage latch (REQ-021 / REQ-023 / BUG-037 / BUG-089).
///
/// Mirrors `SessionRuntime`'s `record_usage`/`last_usage_percent` semantics for
/// consumers that have no `SessionEvent` pump (the aionrs manager). A reading
/// below [`COMPACT_FORCE_PERCENT`] proves a compaction took effect: reset the
/// force latch and clear the pending-compaction markers.
#[derive(Debug, Default)]
pub struct UsageLatch {
    last_usage: std::sync::Mutex<Option<(u64, u64)>>,
    /// Force-compaction latch: true after a compaction took effect; a reading
    /// below the force threshold re-arms it (BUG-089).
    has_compacted: AtomicBool,
    /// BUG-089: a compaction was dispatched and its effect has not been
    /// observed yet.
    compact_pending: AtomicBool,
    /// BUG-089: silent-failure retries since the last effect/terminal.
    compact_retries: AtomicU8,
    /// BUG-089: occupancy when the pending compaction was scheduled (0 = unknown).
    compact_scheduled_percent: AtomicU8,
    /// BUG-089: schedule timestamp (ms since epoch), 0 = none.
    compact_scheduled_at_ms: AtomicI64,
}

impl UsageLatch {
    pub fn new() -> Self {
        Self::default()
    }

    /// Latch one `(total_tokens, context_window)` reading.
    ///
    /// Mirrors `SessionRuntime::record_usage`: zero tokens or a zero window is
    /// ignored; a reading below [`COMPACT_FORCE_PERCENT`] proves a compaction
    /// took effect, so the force latch is re-armed and every pending marker is
    /// settled (BUG-089).
    pub fn record_usage(&self, total_tokens: u64, context_window: u64) -> UsageLatchUpdate {
        if total_tokens == 0 || context_window == 0 {
            return UsageLatchUpdate {
                accepted: false,
                percent: None,
                compact_effect_settled: false,
            };
        }
        *self.last_usage.lock().unwrap_or_else(|poisoned| poisoned.into_inner()) = Some((total_tokens, context_window));
        let percent = usage_percent(total_tokens, context_window);
        let compact_effect_settled = percent.is_some_and(|pct| pct < COMPACT_FORCE_PERCENT);
        if compact_effect_settled {
            self.has_compacted.store(false, Ordering::SeqCst);
            self.settle_compact_effect();
        }
        UsageLatchUpdate {
            accepted: true,
            percent,
            compact_effect_settled,
        }
    }

    pub fn last_usage_percent(&self) -> Option<u8> {
        let (used, window) = (*self.last_usage.lock().unwrap_or_else(|poisoned| poisoned.into_inner()))?;
        usage_percent(used, window)
    }

    pub fn last_usage(&self) -> Option<(u64, u64)> {
        *self.last_usage.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub fn has_compacted(&self) -> bool {
        self.has_compacted.load(Ordering::SeqCst)
    }

    /// Mark the force latch as spent after a compaction took effect.
    pub fn mark_compacted(&self) {
        self.has_compacted.store(true, Ordering::SeqCst);
    }

    /// Explicit force-latch reset: the next at/above-threshold reading may
    /// force compaction again.
    pub fn reset_force_latch(&self) {
        self.has_compacted.store(false, Ordering::SeqCst);
    }

    pub fn should_force(&self) -> bool {
        should_force(self.last_usage_percent(), self.has_compacted())
    }

    /// BUG-089: record a dispatched compaction as pending until its effect is
    /// observed.
    pub fn mark_compact_pending(&self, percent: Option<u8>, now_ms: i64) {
        self.compact_pending.store(true, Ordering::SeqCst);
        self.compact_scheduled_percent
            .store(percent.unwrap_or(0), Ordering::SeqCst);
        self.compact_scheduled_at_ms.store(now_ms, Ordering::SeqCst);
    }

    pub fn record_compact_retry(&self) -> u8 {
        self.compact_retries.fetch_add(1, Ordering::SeqCst).saturating_add(1)
    }

    /// BUG-089: clear every in-memory pending-compaction marker.
    pub fn settle_compact_effect(&self) {
        self.compact_pending.store(false, Ordering::SeqCst);
        self.compact_retries.store(0, Ordering::SeqCst);
        self.compact_scheduled_percent.store(0, Ordering::SeqCst);
        self.compact_scheduled_at_ms.store(0, Ordering::SeqCst);
    }

    pub fn compact_pending(&self) -> bool {
        self.compact_pending.load(Ordering::SeqCst)
    }

    pub fn compact_retries(&self) -> u8 {
        self.compact_retries.load(Ordering::SeqCst)
    }

    pub fn compact_scheduled_percent(&self) -> u8 {
        self.compact_scheduled_percent.load(Ordering::SeqCst)
    }

    pub fn compact_scheduled_at_ms(&self) -> i64 {
        self.compact_scheduled_at_ms.load(Ordering::SeqCst)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn percent_rounds_and_guards_zero_window() {
        assert_eq!(usage_percent(0, 100), Some(0));
        assert_eq!(usage_percent(60, 100), Some(60));
        assert_eq!(usage_percent(6049, 10_000), Some(60));
        assert_eq!(usage_percent(200, 100), Some(100));
        assert_eq!(usage_percent(5, 0), None, "unknown window is not 0%");
    }

    // P5-277: the default asks on EVERY terminal at/above the start threshold;
    // `last_asked_percent` is logged but no longer gates the question.
    #[test]
    fn consult_asks_every_terminal_by_default() {
        let policy = ConsultConfig::default();
        // 59/60/61 boundary.
        assert!(!policy.should_consult(Some(59), None, false, false));
        assert!(policy.should_consult(Some(60), None, false, false));
        assert!(policy.should_consult(Some(61), None, false, false));
        // A flat level (61 → 61) is asked again, and even a drop does not
        // suppress the next terminal's question.
        assert!(policy.should_consult(Some(61), Some(61), false, false));
        assert!(policy.should_consult(Some(61), Some(62), false, false));
        assert!(policy.should_consult(Some(62), Some(61), false, false));
        // No reading / unknown window never consults.
        assert!(!policy.should_consult(None, None, false, false));
    }

    #[test]
    fn consult_requires_no_queued_user_message_and_no_compaction_in_flight() {
        let policy = ConsultConfig::default();
        assert!(
            !policy.should_consult(Some(70), None, true, false),
            "a user message waiting for the next turn must suppress the consultation"
        );
        assert!(
            !policy.should_consult(Some(70), None, false, true),
            "never consult while a compaction/consultation is in flight"
        );
        assert!(
            !ConsultConfig {
                enabled: false,
                ..Default::default()
            }
            .should_consult(Some(70), None, false, false)
        );
    }

    #[test]
    fn consult_step_is_configurable() {
        let policy = ConsultConfig {
            step_percent: 5,
            ..Default::default()
        };
        assert!(!policy.should_consult(Some(64), Some(60), false, false));
        assert!(policy.should_consult(Some(65), Some(60), false, false));
    }

    // P5-277: `AIONUI_COMPACT_CONSULT_STEP_PERCENT=0` is the explicit spelling of
    // the default "ask every terminal"; non-zero values still throttle.
    #[test]
    fn zero_consult_step_means_ask_every_terminal() {
        let zero = ConsultConfig::from_values(None, None, Some("0"), None);
        assert_eq!(zero.step_percent, 0);
        assert!(zero.should_consult(Some(61), Some(61), false, false));

        let two = ConsultConfig::from_values(None, None, Some("2"), None);
        assert_eq!(two.step_percent, 2);
        assert!(!two.should_consult(Some(62), Some(61), false, false));
        assert!(two.should_consult(Some(63), Some(61), false, false));
    }

    #[test]
    fn consult_config_parses_env_values_with_defaults_and_clamps() {
        // Missing → defaults.
        let defaults = ConsultConfig::from_values(None, None, None, None);
        assert_eq!(defaults, ConsultConfig::default());
        // Explicit values.
        let configured = ConsultConfig::from_values(Some("false"), Some("70"), Some("3"), Some("15"));
        assert_eq!(
            configured,
            ConsultConfig {
                enabled: false,
                start_percent: 70,
                step_percent: 3,
                timeout_secs: 15
            }
        );
        // Malformed values fall back; out-of-range start and zero timeout are
        // not accepted. A zero step IS valid (P5-277: 0 = ask every terminal)
        // and equals the default.
        let malformed = ConsultConfig::from_values(Some("maybe"), Some("0"), Some("0"), Some("0"));
        assert_eq!(malformed, ConsultConfig::default());
        let too_high = ConsultConfig::from_values(None, Some("101"), None, None);
        assert_eq!(too_high.start_percent, COMPACT_PROMPT_PERCENT);
        // Common truthy spellings.
        assert!(ConsultConfig::from_values(Some("ON"), None, None, None).enabled);
        assert!(!ConsultConfig::from_values(Some("0"), None, None, None).enabled);
    }

    #[test]
    fn no_compact_requires_a_standalone_line() {
        assert!(answers_no_compact("NO_COMPACT"));
        assert!(answers_no_compact("  NO_COMPACT  \n"));
        assert!(answers_no_compact("Sure.\nNO_COMPACT\n"));
        assert!(!answers_no_compact("NO_COMPACT is not needed"));
        assert!(!answers_no_compact("I would say no_compact"));
        assert!(!answers_no_compact(""));
    }

    // BUG-042: the marker can reach the resolver on the terminal text (or the
    // deferred result frame) instead of through the streaming filter, and a
    // marker that ended the turn without a trailing newline is still standalone.
    #[test]
    fn compact_now_requires_a_standalone_line() {
        assert!(answers_compact_now("[COMPACT_NOW]"));
        assert!(answers_compact_now("  [COMPACT_NOW]  \n"));
        assert!(answers_compact_now("Sure.\n[COMPACT_NOW]"));
        assert!(!answers_compact_now("use [COMPACT_NOW] here"));
        assert!(!answers_compact_now("[COMPACT_NOW] means compact now"));
        assert!(!answers_compact_now("NO_COMPACT"));
        assert!(!answers_compact_now(""));
    }

    #[test]
    fn force_is_the_backstop_and_runs_once() {
        assert!(!should_force(Some(74), false));
        assert!(should_force(Some(75), false));
        assert!(
            !should_force(Some(95), true),
            "a second compaction must not be forced by the same threshold"
        );
        assert!(!should_force(None, false));
    }

    #[test]
    fn filter_strips_a_standalone_marker_line() {
        let mut f = CompactMarkerFilter::new();
        let out = f.filter("done\n[COMPACT_NOW]\n");
        assert_eq!(out, "done\n");
        assert!(f.requested);
    }

    #[test]
    fn filter_strips_an_indented_standalone_marker() {
        let mut f = CompactMarkerFilter::new();
        let out = f.filter("done\n   [COMPACT_NOW]   \nnext");
        assert_eq!(out, "done\nnext");
        assert!(f.requested);
        assert_eq!(f.finish(), "");
    }

    #[test]
    fn filter_treats_a_marker_at_turn_end_as_standalone() {
        let mut f = CompactMarkerFilter::new();
        let out = f.filter("done\n[COMPACT_NOW]");
        assert_eq!(out, "done\n");
        // Whether the marker is standalone depends on the rest of the line, so
        // the decision lands at turn end.
        assert_eq!(f.finish(), "");
        assert!(f.requested, "a marker at end-of-turn has no trailing newline");
    }

    #[test]
    fn filter_strips_a_marker_split_across_chunks() {
        let mut f = CompactMarkerFilter::new();
        let a = f.filter("done\n[COMP");
        assert_eq!(a, "done\n", "the partial marker is withheld");
        let b = f.filter("ACT_NOW]\nnext");
        assert_eq!(b, "next", "the standalone marker line is suppressed whole");
        assert!(f.requested);
        assert_eq!(f.finish(), "");
    }

    // The production misfire: the marker quoted INSIDE prose (a reply that
    // explains this very feature) must not trigger a compaction.
    #[test]
    fn filter_ignores_a_marker_quoted_inline() {
        let mut f = CompactMarkerFilter::new();
        assert_eq!(
            f.filter("Reply with [COMPACT_NOW] on its own line to compact."),
            "Reply with [COMPACT_NOW] on its own line to compact."
        );
        assert!(!f.requested, "an inline mention must never trigger");
        assert_eq!(f.finish(), "");
    }

    #[test]
    fn filter_ignores_a_marker_with_trailing_prose_on_the_same_line() {
        let mut f = CompactMarkerFilter::new();
        let out = f.filter("[COMPACT_NOW] means compact now\n");
        assert_eq!(out, "[COMPACT_NOW] means compact now\n");
        assert!(!f.requested);
    }

    #[test]
    fn filter_releases_a_false_prefix_at_turn_end() {
        let mut f = CompactMarkerFilter::new();
        // "see [COMP" can never become a STANDALONE marker line, so it streams
        // out immediately instead of being withheld.
        assert_eq!(f.filter("see [COMP"), "see [COMP");
        assert_eq!(f.finish(), "");
        assert!(!f.requested);
    }

    #[test]
    fn filter_keeps_ordinary_brackets_intact() {
        let mut f = CompactMarkerFilter::new();
        assert_eq!(f.filter("[note] ok\n"), "[note] ok\n");
        assert_eq!(f.finish(), "");
        assert!(!f.requested);
    }

    #[test]
    fn filter_handles_multibyte_text_safely() {
        let mut f = CompactMarkerFilter::new();
        assert_eq!(f.filter("完成\n[COMP"), "完成\n");
        assert_eq!(f.filter("ACT_NOW]\n好"), "好");
        assert!(f.requested);
        assert_eq!(f.finish(), "");
    }

    // Streaming must not withhold ordinary text: a long line that does not start
    // with '[' is emitted immediately, not buffered until its newline.
    #[test]
    fn filter_streams_ordinary_text_without_line_buffering() {
        let mut f = CompactMarkerFilter::new();
        assert_eq!(f.filter("The quick brown fox"), "The quick brown fox");
        assert_eq!(f.filter(" jumps over"), " jumps over");
        assert_eq!(f.finish(), "");
    }

    // -- BUG-037 Phase 1: shared UsageLatch ----------------------------------

    #[test]
    fn usage_latch_thresholds_and_zero_window_guard() {
        let latch = UsageLatch::new();
        assert_eq!(latch.last_usage_percent(), None);
        assert_eq!(latch.last_usage(), None);
        assert!(!latch.should_force());

        // Rounding and clamping match compact_policy::usage_percent.
        let update = latch.record_usage(6000, 10_000);
        assert!(update.accepted);
        assert_eq!(update.percent, Some(60));
        assert_eq!(latch.last_usage_percent(), Some(60));
        assert_eq!(latch.last_usage(), Some((6000, 10_000)));

        // A zero/unknown window is ignored, never "0% safe".
        let ignored = latch.record_usage(9999, 0);
        assert!(!ignored.accepted, "a zero context window must be ignored");
        assert_eq!(ignored.percent, None);
        assert_eq!(
            latch.last_usage_percent(),
            Some(60),
            "an ignored reading must not overwrite the previous occupancy"
        );
        let zero_usage = latch.record_usage(0, 10_000);
        assert!(!zero_usage.accepted, "a zero token reading must be ignored");
        assert_eq!(latch.last_usage(), Some((6000, 10_000)));
    }

    #[test]
    fn usage_latch_below_force_threshold_resets_latch_and_settles_effect() {
        let latch = UsageLatch::new();
        latch.record_usage(80_000, 100_000);
        latch.mark_compacted();
        latch.mark_compact_pending(Some(80), 1234);
        assert_eq!(latch.record_compact_retry(), 1);
        assert!(latch.has_compacted());
        assert!(latch.compact_pending());
        assert_eq!(latch.compact_retries(), 1);
        assert_eq!(latch.compact_scheduled_percent(), 80);
        assert_eq!(latch.compact_scheduled_at_ms(), 1234);
        assert!(!latch.should_force(), "the force latch suppresses a second force");

        // Still at/above the force threshold: no effect proof, latch untouched.
        let high = latch.record_usage(75_000, 100_000);
        assert_eq!(high.percent, Some(75));
        assert!(!high.compact_effect_settled);
        assert!(latch.has_compacted());
        assert!(latch.compact_pending());

        // Below the force threshold: effect observed -> force latch re-armed
        // and every pending-compaction marker settled (BUG-089 equivalent).
        let low = latch.record_usage(74_000, 100_000);
        assert_eq!(low.percent, Some(74));
        assert!(low.compact_effect_settled);
        assert!(!latch.has_compacted(), "below force threshold must re-arm the latch");
        assert!(!latch.compact_pending(), "pending compaction must be settled");
        assert_eq!(latch.compact_retries(), 0);
        assert_eq!(latch.compact_scheduled_percent(), 0);
        assert_eq!(latch.compact_scheduled_at_ms(), 0);
        assert!(!latch.should_force(), "74% is below the force threshold");

        // Climbing back to the threshold forces again.
        latch.record_usage(75_000, 100_000);
        assert!(latch.should_force(), "75% must force again after the latch re-armed");
    }

    #[test]
    fn usage_latch_force_latch_reset_and_zero_window_keep_state() {
        let latch = UsageLatch::new();
        latch.record_usage(75_000, 100_000);
        assert!(latch.should_force(), "75% must request a forced compaction");
        latch.mark_compacted();
        assert!(
            !latch.should_force(),
            "after a compaction the force latch suppresses repeats"
        );

        // Zero window must not reset or overwrite the force/latch state.
        let ignored = latch.record_usage(1000, 0);
        assert!(!ignored.accepted);
        assert!(latch.has_compacted());
        assert!(!latch.should_force());
        assert_eq!(latch.last_usage_percent(), Some(75));

        // Explicit force reset re-arms the backstop.
        latch.reset_force_latch();
        assert!(!latch.has_compacted());
        assert!(latch.should_force());
    }

    // -- REQ-034: three-way consultation prompt and multi-marker filter -------

    #[test]
    fn three_way_consult_prompt_and_legacy_prompt_bytes() {
        let legacy = consult_prompt(Some(72), false);
        assert_eq!(legacy, COMPACT_CONSULT_PROMPT);
        assert_eq!(legacy.as_bytes(), COMPACT_CONSULT_PROMPT.as_bytes());
        assert!(!legacy.contains(CLEAR_MARKER));

        // Direction A (REQ-034 §9): the team prompt prefers CLEAR for an idle or
        // finished member and reserves COMPACT for active/soon-continuing work.
        let team = consult_prompt(Some(72), true);
        assert_eq!(
            team,
            "Context compaction check. Current context occupancy is 72%. Reply with exactly one line and nothing else: \
[CLEAR_NOW] if the current task is finished or there are no unfinished subtasks or pending follow-up, and this context is unlikely to be reused soon (prefer this for an idle team member session), \
[COMPACT_NOW] only if you are in the middle of an active task or expect to continue the same work in this context soon, \
or NO_COMPACT if you are not sure. \
Do not call any tools. Do not explain your answer."
        );
        assert!(team.contains("72%"), "{team}");
        assert!(team.contains(COMPACT_MARKER), "{team}");
        assert!(team.contains(CLEAR_MARKER), "{team}");
        assert!(team.contains(NO_COMPACT_MARKER), "{team}");
        assert!(team.contains("exactly one line"), "{team}");
        assert!(team.contains("Do not call any tools"), "{team}");
        assert!(team.contains("Do not explain"), "{team}");
        assert!(team.contains("prefer this for an idle team member session"), "{team}");
        assert!(
            team.contains("there are no unfinished subtasks or pending follow-up"),
            "{team}"
        );
        assert!(
            team.contains("only if you are in the middle of an active task"),
            "{team}"
        );
        let clear_at = team.find(CLEAR_MARKER).expect("CLEAR marker in prompt");
        let compact_at = team.find(COMPACT_MARKER).expect("COMPACT marker in prompt");
        assert!(clear_at < compact_at, "CLEAR must be offered before COMPACT: {team}");
        // The old team wording (task still in progress → COMPACT) is gone.
        assert!(
            !team.contains("if the task is still in progress or this context is still useful"),
            "{team}"
        );
        assert!(team.as_bytes() != legacy.as_bytes(), "team prompt changed from legacy");

        let unknown = consult_prompt(None, true);
        assert!(unknown.contains("unknown"), "{unknown}");
        assert!(!unknown.contains("72%"), "{unknown}");
        assert_eq!(
            unknown,
            "Context compaction check. Current context occupancy is unknown. Reply with exactly one line and nothing else: \
[CLEAR_NOW] if the current task is finished or there are no unfinished subtasks or pending follow-up, and this context is unlikely to be reused soon (prefer this for an idle team member session), \
[COMPACT_NOW] only if you are in the middle of an active task or expect to continue the same work in this context soon, \
or NO_COMPACT if you are not sure. \
Do not call any tools. Do not explain your answer."
        );
    }

    #[test]
    fn answers_clear_now_requires_a_standalone_line() {
        assert!(answers_clear_now("[CLEAR_NOW]"));
        assert!(answers_clear_now("  [CLEAR_NOW]  \n"));
        assert!(answers_clear_now("Sure.\n[CLEAR_NOW]\n"));
        assert!(!answers_clear_now("use [CLEAR_NOW] here"));
        assert!(!answers_clear_now("[CLEAR_NOW] means clear"));
        assert!(!answers_clear_now("[COMPACT_NOW]"));
        assert!(!answers_clear_now(""));
    }

    #[test]
    fn filter_strips_clear_marker_and_tracks_both_markers() {
        let mut f = CompactMarkerFilter::new();
        assert_eq!(f.filter("[CLEAR_NOW]\n"), "");
        assert!(f.clear_requested);
        assert!(!f.requested);
        assert_eq!(f.finish(), "");

        let mut both = CompactMarkerFilter::new();
        assert_eq!(both.filter("done\n[COMPACT_NOW]\n[CLEAR_NOW]\nnext"), "done\nnext");
        assert!(both.requested && both.clear_requested);
        assert_eq!(both.finish(), "");

        // Reverse order keeps both flags too (the resolver picks COMPACT).
        let mut reversed = CompactMarkerFilter::new();
        assert_eq!(reversed.filter("x\n[CLEAR_NOW]\n[COMPACT_NOW]\n"), "x\n");
        assert!(reversed.requested && reversed.clear_requested);
    }

    #[test]
    fn filter_handles_shared_prefix_split_chunks_and_eof() {
        // `[CL` then `EAR_NOW]` shares the `[C` prefix with COMPACT.
        let mut f = CompactMarkerFilter::new();
        assert_eq!(f.filter("done\n[CL"), "done\n");
        assert_eq!(f.filter("EAR_NOW]\nnext"), "next");
        assert!(f.clear_requested && !f.requested);
        assert_eq!(f.finish(), "");

        // Ambiguous `[C` resolves to COMPACT when the rest arrives.
        let mut c = CompactMarkerFilter::new();
        assert_eq!(c.filter("a\n[C"), "a\n");
        assert_eq!(c.filter("OMPACT_NOW]\nb"), "b");
        assert!(c.requested && !c.clear_requested);

        // EOF right after CLEAR with no trailing newline.
        let mut eof = CompactMarkerFilter::new();
        assert_eq!(eof.filter("done\n[CLEAR_NOW]"), "done\n");
        assert_eq!(eof.finish(), "");
        assert!(eof.clear_requested);

        // Inline mentions and trailing prose stay ordinary text.
        let mut inline = CompactMarkerFilter::new();
        assert_eq!(
            inline.filter("see [CLEAR_NOW] here\n[CLEAR_NOW] means clear"),
            "see [CLEAR_NOW] here\n[CLEAR_NOW] means clear"
        );
        assert!(!inline.clear_requested);
        assert_eq!(inline.finish(), "");
    }
}
