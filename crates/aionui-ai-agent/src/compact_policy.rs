//! Context-compaction policy (REQ-021).
//!
//! Long conversations periodically degrade because the model's chunked KV cache
//! develops blind spots; compacting the context is the only client-side relief.
//! The model, not the client, decides WHEN: above a soft threshold every turn
//! carries a hint, and the model answers `[COMPACT_NOW]` at a natural stopping
//! point. A hard threshold is the backstop for a model that never cooperates.
//!
//! Pure policy only — the pump owns the wiring (usage latch, stream filtering,
//! post-terminal dispatch), which keeps every rule here unit-testable.

/// Usage (%) at or above which every outbound turn carries the compaction hint.
pub const COMPACT_PROMPT_PERCENT: u8 = 60;

/// Usage (%) at or above which compaction is forced without waiting for the
/// model's marker. Backstop only: it costs a possibly-premature compaction.
/// Usage (%) at or above which compaction is forced without waiting for the
/// model's marker. Backstop only: it costs a possibly-premature compaction.
pub const COMPACT_FORCE_PERCENT: u8 = 75;

/// The exact token the model is asked to emit. Stripped before it can reach the
/// user, so it is a private contract between the hint and this filter.
pub const COMPACT_MARKER: &str = "[COMPACT_NOW]";

/// Compile-time sanity: the soft threshold must stay below the hard one.
const _: () = assert!(COMPACT_PROMPT_PERCENT < COMPACT_FORCE_PERCENT);

/// Model-facing hint for a turn sent at `percent` occupancy.
pub fn compact_hint_text(percent: u8) -> String {
    format!(
        "The conversation context is at {percent}% of the window. If you have reached a \
         natural stopping point in the current task, reply with {COMPACT_MARKER} on its own \
         line to compact the conversation. Do not emit it mid-task."
    )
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

/// Whether the soft hint belongs on the next outbound turn.
pub fn should_hint(percent: Option<u8>) -> bool {
    percent.is_some_and(|p| p >= COMPACT_PROMPT_PERCENT)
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

/// Streaming filter that removes [`COMPACT_MARKER`] from model output and
/// records that the model asked to compact.
///
/// The model streams in arbitrary chunks, so the marker can be split across
/// frames (`"[COMP"`, `"ACT_NOW]"`). A tail that is a proper prefix of the
/// marker is therefore held back until the next chunk proves or disproves it;
/// `finish()` releases whatever is still held when the turn ends.
#[derive(Debug, Default)]
pub struct CompactMarkerFilter {
    pending: String,
    /// Sticky for the turn: set once the marker was seen, so the pump knows to
    /// compact after the terminal.
    pub requested: bool,
}

impl CompactMarkerFilter {
    pub fn new() -> Self {
        Self::default()
    }

    /// Feed one text chunk; returns the text safe to forward to the user.
    pub fn filter(&mut self, chunk: &str) -> String {
        self.pending.push_str(chunk);
        while let Some(pos) = self.pending.find(COMPACT_MARKER) {
            self.pending.replace_range(pos..pos + COMPACT_MARKER.len(), "");
            self.requested = true;
        }
        let keep = trailing_marker_prefix_len(&self.pending);
        let split = self.pending.len() - keep;
        let out = self.pending[..split].to_owned();
        self.pending = self.pending[split..].to_owned();
        out
    }

    /// Release the held tail at the end of a turn (it was not the marker).
    pub fn finish(&mut self) -> String {
        std::mem::take(&mut self.pending)
    }
}

/// Length (bytes) of the longest suffix of `text` that is a proper prefix of
/// [`COMPACT_MARKER`]. Only ASCII slices are considered, so the returned length
/// always lands on a UTF-8 char boundary.
fn trailing_marker_prefix_len(text: &str) -> usize {
    let max = COMPACT_MARKER.len().saturating_sub(1);
    let limit = max.min(text.len());
    (1..=limit)
        .rev()
        .find(|&k| text.ends_with(&COMPACT_MARKER[..k]))
        .unwrap_or(0)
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

    #[test]
    fn hint_starts_at_the_soft_threshold_only() {
        assert!(!should_hint(None));
        assert!(!should_hint(Some(59)));
        assert!(should_hint(Some(60)));
        assert!(should_hint(Some(74)));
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
    fn hint_names_the_marker_and_the_percent() {
        let text = compact_hint_text(63);
        assert!(text.contains("63%"));
        assert!(text.contains(COMPACT_MARKER));
        assert!(text.contains("own line"));
        assert!(text.contains("mid-task"));
    }

    #[test]
    fn filter_strips_a_marker_in_one_chunk() {
        let mut f = CompactMarkerFilter::new();
        let out = f.filter("done\n[COMPACT_NOW]\n");
        assert_eq!(out, "done\n\n");
        assert!(f.requested);
    }

    #[test]
    fn filter_strips_a_marker_split_across_chunks() {
        let mut f = CompactMarkerFilter::new();
        let a = f.filter("done\n[COMP");
        assert_eq!(a, "done\n", "the partial marker is withheld");
        let b = f.filter("ACT_NOW]\nnext");
        // marker removed; the held "[COMP" must NOT leak
        assert_eq!(b, "\nnext");
        assert!(f.requested);
    }

    #[test]
    fn filter_releases_a_false_prefix_at_turn_end() {
        let mut f = CompactMarkerFilter::new();
        assert_eq!(f.filter("see [COMP"), "see ");
        assert_eq!(f.finish(), "[COMP");
        assert!(!f.requested);
    }

    #[test]
    fn filter_keeps_ordinary_brackets_intact() {
        let mut f = CompactMarkerFilter::new();
        assert_eq!(f.filter("[note] ok"), "[note] ok");
        assert_eq!(f.finish(), "");
        assert!(!f.requested);
    }

    #[test]
    fn filter_handles_multibyte_text_safely() {
        let mut f = CompactMarkerFilter::new();
        assert_eq!(f.filter("完成[COMP"), "完成");
        assert_eq!(f.filter("ACT_NOW]好"), "好");
        assert!(f.requested);
    }
}
