//! Exact-shape filter for ACP API-retry status lines (upstream #4259 / BUG-063).
//!
//! `pi-acp` emits retry progress as ordinary `agent_message_chunk` assistant
//! text (`Retrying (attempt N/M, waiting Xs)...`, `Retrying...`,
//! `Retry finished, resuming.`). Left unfiltered, those lines become persisted
//! assistant `text` messages and pollute the chat history.
//!
//! Text is normally delivered as its own chunk, but an incremental stream may
//! split it across chunks. The filter therefore buffers text only while the
//! pending string can still become one of the exact retry-status forms
//! (bounded by [`AUTO_RETRY_MAX_HELD_BYTES`]); anything that diverges from the
//! grammar — including normal prose that merely starts with "Retrying" — is
//! released unchanged. A complete match is reported as `Retry` so the caller
//! can surface it as a transient Notice/Tip instead of assistant text.

/// Superseding key for the retry notice: one card replaces the previous
/// attempt instead of stacking.
pub const ACP_AUTO_RETRY_NOTICE_KEY: &str = "acp-auto-retry";

/// Upper bound for buffering a possible retry-status message. The longest
/// accepted form ("Retrying (attempt 123/456, waiting 123.4s)...") is far below
/// this; anything longer cannot be one and is flushed as plain text.
const AUTO_RETRY_MAX_HELD_BYTES: usize = 96;

/// Exact retry status strings pi-acp emits without attempt numbers.
const AUTO_RETRY_FIXED: [&str; 2] = ["Retrying...", "Retry finished, resuming."];

/// Result of feeding one text chunk into [`AutoRetryTextFilter`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AutoRetryTextOutcome {
    /// The chunk is now buffered; emit nothing yet.
    Hold,
    /// The buffer completes one retry-status message (trimmed). Emit it as a
    /// status notice, not as assistant text.
    Retry(String),
    /// The buffer is normal text (possibly accumulated across chunks). Emit it
    /// as assistant text.
    Text(String),
}

/// How a pending text buffer relates to the retry-status grammar.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RetryTextShape {
    /// The whole trimmed buffer is one retry-status message.
    Exact,
    /// The trimmed buffer is still a prefix of a possible retry-status message.
    PossiblePrefix,
    /// Not a retry-status message; flush as normal text.
    Plain,
}

/// Stateful filter over the text chunks of one ACP connection/turn stream.
#[derive(Default)]
pub struct AutoRetryTextFilter {
    pending: String,
}

impl AutoRetryTextFilter {
    /// Feed one text chunk and decide what to emit.
    pub fn push(&mut self, text: &str) -> AutoRetryTextOutcome {
        self.pending.push_str(text);
        match classify_auto_retry_text(&self.pending) {
            RetryTextShape::Exact => {
                let message = self.pending.trim().to_owned();
                self.pending.clear();
                AutoRetryTextOutcome::Retry(message)
            }
            RetryTextShape::PossiblePrefix => AutoRetryTextOutcome::Hold,
            RetryTextShape::Plain => match self.flush() {
                Some(text) => AutoRetryTextOutcome::Text(text),
                None => AutoRetryTextOutcome::Hold,
            },
        }
    }

    /// Release any buffered text as normal text (turn end / EOF / a non-text
    /// event). Whitespace-only leftovers return `None` rather than opening an
    /// empty text bubble.
    pub fn flush(&mut self) -> Option<String> {
        if self.pending.trim().is_empty() {
            self.pending.clear();
            return None;
        }
        Some(std::mem::take(&mut self.pending))
    }
}

fn take_ascii_digits(s: &str) -> (&str, &str) {
    let n = s.bytes().take_while(u8::is_ascii_digit).count();
    s.split_at(n)
}

/// Grammar for the numbered retry line:
/// `Retrying (attempt N/M, waiting Xs)...` (N/M digits, X digits with optional
/// one decimal part). Returns `PossiblePrefix` while the text could still grow
/// into a complete line.
fn classify_attempt_retry(rest: &str) -> RetryTextShape {
    let (attempt_digits, r) = take_ascii_digits(rest);
    if r.is_empty() {
        return RetryTextShape::PossiblePrefix;
    }
    if attempt_digits.is_empty() {
        return RetryTextShape::Plain;
    }
    let Some(r) = r.strip_prefix('/') else {
        return RetryTextShape::Plain;
    };
    let (max_digits, r) = take_ascii_digits(r);
    if r.is_empty() {
        return RetryTextShape::PossiblePrefix;
    }
    if max_digits.is_empty() {
        return RetryTextShape::Plain;
    }
    let Some(r) = r.strip_prefix(", waiting ") else {
        return if ", waiting ".starts_with(r) {
            RetryTextShape::PossiblePrefix
        } else {
            RetryTextShape::Plain
        };
    };
    let (int_digits, mut r) = take_ascii_digits(r);
    if r.is_empty() {
        return RetryTextShape::PossiblePrefix;
    }
    if int_digits.is_empty() {
        return RetryTextShape::Plain;
    }
    if let Some(after_dot) = r.strip_prefix('.') {
        let (frac_digits, r2) = take_ascii_digits(after_dot);
        if r2.is_empty() {
            return RetryTextShape::PossiblePrefix;
        }
        if frac_digits.is_empty() {
            return RetryTextShape::Plain;
        }
        r = r2;
    }
    const TAIL: &str = "s)...";
    let Some(r) = r.strip_prefix(TAIL) else {
        return if TAIL.starts_with(r) {
            RetryTextShape::PossiblePrefix
        } else {
            RetryTextShape::Plain
        };
    };
    if r.is_empty() {
        RetryTextShape::Exact
    } else {
        RetryTextShape::Plain
    }
}

fn classify_auto_retry_text(pending: &str) -> RetryTextShape {
    let trimmed = pending.trim();
    if trimmed.is_empty() {
        return RetryTextShape::PossiblePrefix;
    }
    if trimmed.len() > AUTO_RETRY_MAX_HELD_BYTES {
        return RetryTextShape::Plain;
    }
    if AUTO_RETRY_FIXED.contains(&trimmed) {
        return RetryTextShape::Exact;
    }
    const HEAD: &str = "Retrying (attempt ";
    let attempt = match trimmed.strip_prefix(HEAD) {
        Some(rest) => classify_attempt_retry(rest),
        None if HEAD.starts_with(trimmed) => RetryTextShape::PossiblePrefix,
        None => RetryTextShape::Plain,
    };
    if attempt == RetryTextShape::Exact {
        return RetryTextShape::Exact;
    }
    if attempt == RetryTextShape::PossiblePrefix || AUTO_RETRY_FIXED.iter().any(|form| form.starts_with(trimmed)) {
        RetryTextShape::PossiblePrefix
    } else {
        RetryTextShape::Plain
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn grammar_matches_only_exact_status_lines() {
        assert_eq!(
            classify_auto_retry_text("Retrying..."),
            RetryTextShape::Exact,
            "pi-acp's fieldless fallback line"
        );
        assert_eq!(
            classify_auto_retry_text("Retry finished, resuming."),
            RetryTextShape::Exact
        );
        assert_eq!(
            classify_auto_retry_text("Retrying (attempt 1/3, waiting 2s)..."),
            RetryTextShape::Exact
        );
        assert_eq!(
            classify_auto_retry_text("Retrying (attempt 12/20, waiting 0.5s)..."),
            RetryTextShape::Exact
        );
        // Streaming prefixes stay buffered.
        assert_eq!(classify_auto_retry_text("Retrying"), RetryTextShape::PossiblePrefix);
        assert_eq!(
            classify_auto_retry_text("Retrying (attempt 1/3, waiting 2s)"),
            RetryTextShape::PossiblePrefix
        );
        assert_eq!(
            classify_auto_retry_text("Retry finished, resuming"),
            RetryTextShape::PossiblePrefix
        );
        assert_eq!(classify_auto_retry_text(""), RetryTextShape::PossiblePrefix);
        // Anything that leaves the exact grammar is normal text, never clipped.
        assert_eq!(
            classify_auto_retry_text("Retry finished, resuming. Then more"),
            RetryTextShape::Plain
        );
        assert_eq!(
            classify_auto_retry_text("Retrying (this is my code)"),
            RetryTextShape::Plain
        );
        assert_eq!(
            classify_auto_retry_text("Retrying is normal text."),
            RetryTextShape::Plain
        );
        assert_eq!(
            classify_auto_retry_text("Retrying (attempt x/3, waiting 2s)..."),
            RetryTextShape::Plain
        );
        assert_eq!(
            classify_auto_retry_text("Retrying (attempt /3, waiting 2s)..."),
            RetryTextShape::Plain
        );
        assert_eq!(
            classify_auto_retry_text("Retrying (attempt 1/, waiting 2s)..."),
            RetryTextShape::Plain
        );
        assert_eq!(
            classify_auto_retry_text("Retrying (attempt 1/3, waiting s)..."),
            RetryTextShape::Plain
        );
        assert_eq!(
            classify_auto_retry_text("Retrying (attempt 1/3, waiting 2s)... extra"),
            RetryTextShape::Plain
        );
    }

    #[test]
    fn filter_joins_split_retry_chunks_and_preserves_normal_text() {
        let mut filter = AutoRetryTextFilter::default();
        assert_eq!(
            filter.push("Retrying (attempt 1/3, waiting 2s)..."),
            AutoRetryTextOutcome::Retry("Retrying (attempt 1/3, waiting 2s)...".into())
        );

        // Split across three chunks.
        assert_eq!(filter.push("Retrying (attempt 2"), AutoRetryTextOutcome::Hold);
        assert_eq!(filter.push("/3, wait"), AutoRetryTextOutcome::Hold);
        assert_eq!(
            filter.push("ing 4s)..."),
            AutoRetryTextOutcome::Retry("Retrying (attempt 2/3, waiting 4s)...".into())
        );

        // Normal prose that starts like a retry line is held one chunk, then
        // flushed whole.
        assert_eq!(filter.push("Retrying "), AutoRetryTextOutcome::Hold);
        assert_eq!(
            filter.push("is my code."),
            AutoRetryTextOutcome::Text("Retrying is my code.".into())
        );

        // Diverging on the first chunk flushes immediately.
        assert_eq!(
            filter.push("Retrying (this is my code)"),
            AutoRetryTextOutcome::Text("Retrying (this is my code)".into())
        );

        // A held prefix is released by flush(), not lost.
        assert_eq!(filter.push("Retry finished"), AutoRetryTextOutcome::Hold);
        assert_eq!(filter.flush().as_deref(), Some("Retry finished"));
        assert_eq!(filter.flush(), None, "flush is idempotent once empty");
    }
}
