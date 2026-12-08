//! Size aionrs' compaction thresholds to the provider's configured window.
//!
//! aionrs defaults assume a 200K window (`output_reserve` 20K,
//! `autocompact_buffer` 13K), so the autocompact trigger sits at ~167K. A
//! model with a smaller window (e.g. 121K, AionUi #1090) overflows the
//! provider before that trigger ever fires. AionCore knows the window stored
//! on the provider row, so it points the engine at the real window here.
//!
//! Only the window is taken from the provider; the reserve/threshold policy
//! stays at its configured defaults, except for the two guards below that keep
//! the derived thresholds from degenerating on tiny windows.

use aion_config::compact::CompactConfig;

/// Windows at or below this cannot fit aionrs' fixed ~20K summarization
/// completion budget, so a successful autocompact is unlikely.
const MIN_SUMMARIZABLE_WINDOW: usize = 25_000;

/// Apply `provider_context_limit` to `compact`, returning the window used.
///
/// `None` (or `<= 0`) leaves the config untouched — the standalone default is
/// kept rather than guessing a window.
pub(crate) fn apply_context_window(compact: &mut CompactConfig, provider_context_limit: Option<i64>) -> Option<u64> {
    let window = usize::try_from(provider_context_limit.filter(|value| *value > 0)?).ok()?;
    compact.context_window = window;

    // Defaults subtract output_reserve + autocompact_buffer (33K by default).
    // Below that the derived threshold saturates to zero and autocompact would
    // fire on every call; pin half the window instead so it still triggers at
    // a meaningful point. `autocompact_threshold_pct` ignores the reserves.
    let declared_floor = compact.output_reserve.saturating_add(compact.autocompact_buffer);
    if window <= declared_floor {
        compact.autocompact_threshold_pct = Some(50);
    }

    // The emergency limit is `window - emergency_buffer`; below the buffer it
    // would be zero and every call would be blocked. Keep it positive.
    if window <= compact.emergency_buffer {
        compact.emergency_buffer = (window / 10).max(1);
    }

    if window < MIN_SUMMARIZABLE_WINDOW {
        tracing::warn!(
            window_tokens = window,
            "provider context window is smaller than the compaction summarization budget; autocompact may fail"
        );
    }

    Some(window as u64)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn default_compact() -> CompactConfig {
        CompactConfig::default()
    }

    #[test]
    fn uses_the_provider_window_when_configured() {
        let mut compact = default_compact();
        let window = apply_context_window(&mut compact, Some(121_000));
        assert_eq!(window, Some(121_000));
        assert_eq!(compact.context_window, 121_000);
        assert_eq!(
            compact.autocompact_threshold_pct, None,
            "the default reserve policy still applies for a normal window"
        );
    }

    #[test]
    fn keeps_defaults_without_a_usable_limit() {
        let mut compact = default_compact();
        let before = compact.clone();
        assert_eq!(apply_context_window(&mut compact, None), None);
        assert_eq!(apply_context_window(&mut compact, Some(0)), None);
        assert_eq!(apply_context_window(&mut compact, Some(-1)), None);
        assert_eq!(compact.context_window, before.context_window);
        assert_eq!(compact.autocompact_threshold_pct, before.autocompact_threshold_pct);
        assert_eq!(compact.emergency_buffer, before.emergency_buffer);
    }

    #[test]
    fn tiny_window_keeps_thresholds_positive() {
        let mut compact = default_compact();
        apply_context_window(&mut compact, Some(10_000));
        assert_eq!(compact.context_window, 10_000);
        assert_eq!(
            compact.autocompact_threshold_pct,
            Some(50),
            "below the reserve floor the trigger must not saturate to zero"
        );
        assert!(
            10_000usize.saturating_sub(compact.emergency_buffer) > 0,
            "the emergency limit must stay above zero"
        );
        assert!(compact.emergency_buffer < 10_000);
    }

    #[test]
    fn window_equal_to_the_reserve_floor_pins_the_percentage() {
        let mut compact = default_compact();
        let floor = compact.output_reserve + compact.autocompact_buffer;
        apply_context_window(&mut compact, Some(floor as i64));
        assert_eq!(compact.autocompact_threshold_pct, Some(50));
    }
}
