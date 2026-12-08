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

/// Model-facing hint for a turn sent at `percent` occupancy of a `window`-token
/// context, with `used` tokens currently occupied.
pub fn compact_hint_text(percent: u8, used: u64, window: u64) -> String {
    format!(
        "The conversation context is at {percent}% of a {window}-token window \
         ({used} tokens used). If you have reached a natural stopping point in the current \
         task, reply with {COMPACT_MARKER} on its own line to compact the conversation. \
         Do not emit it mid-task."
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
    /// Sticky for the turn: set once a standalone marker was consumed.
    pub requested: bool,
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
            // A line that starts with '[' may be a marker. Decide once enough
            // characters (or the end of input) are available.
            if !rest.starts_with(COMPACT_MARKER) {
                if COMPACT_MARKER.starts_with(rest) && !final_chunk {
                    return out; // undecided prefix; wait for more
                }
                out.push_str(&self.pending[..ws_len]);
                self.pending.drain(..ws_len);
                self.at_line_start = false;
                continue;
            }
            // Full marker at line start: standalone only if the rest of the line
            // is whitespace (or the turn ended).
            let after = &rest[COMPACT_MARKER.len()..];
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
                self.requested = true;
                return out;
            }
            if remainder.starts_with('\n') {
                // Standalone marker line: suppress marker, trailing whitespace
                // and its newline.
                self.pending.drain(..ws_len + COMPACT_MARKER.len() + trailing_ws + 1);
                self.at_line_start = true;
                self.requested = true;
                continue;
            }
            // Inline use (e.g. "use [COMPACT_NOW] here"): ordinary text.
            out.push_str(&self.pending[..ws_len]);
            self.pending.drain(..ws_len);
            self.at_line_start = false;
        }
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
    fn hint_names_the_marker_and_the_usage() {
        let text = compact_hint_text(63, 63_000, 100_000);
        assert!(text.contains("63%"));
        assert!(text.contains("100000-token window"));
        assert!(text.contains("63000 tokens used"));
        assert!(text.contains(COMPACT_MARKER));
        assert!(text.contains("own line"));
        assert!(text.contains("mid-task"));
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
}
