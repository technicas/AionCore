//! Size aionrs' compaction thresholds to the provider's configured window.
//!
//! aionrs defaults assume a 200K window (`output_reserve` 20K,
//! `autocompact_buffer` 13K), so the autocompact trigger sits at ~167K. A
//! model with a smaller window (e.g. 121K, AionUi #1090) overflows the
//! provider before that trigger ever fires. AionCore knows the window stored
//! on the provider row, so it points the engine at the real window here.
//!
//! Only the window is taken from the provider; the reserve/threshold policy
//! stays at its configured defaults, except for the guards below that keep the
//! derived thresholds from degenerating on tiny windows or from waiting until
//! ~97% on large windows.
//!
//! aionrs picks `window * autocompact_threshold_pct / 100` when a percentage
//! is set and `window - output_reserve - autocompact_buffer` otherwise. AionCore
//! keeps the effective trigger at `min(window - reserves, 75% of window)`:
//! windows up to 132K (with the default 33K reserves) keep the reserve
//! formula, larger windows switch to the 75% hard cap so a 1M model compacts
//! at 750K instead of 967K. The 25% headroom of the cap is at least 33K for
//! every window above 132K, so it still covers the output reserve + buffer.

use aion_config::compact::CompactConfig;

/// Windows at or below this cannot fit aionrs' fixed ~20K summarization
/// completion budget, so a successful autocompact is unlikely.
const MIN_SUMMARIZABLE_WINDOW: usize = 25_000;

/// Upper bound for the autocompact trigger as a percentage of the provider
/// window. Aligns with AionCore's own hard-compaction threshold
/// (`compact_policy::COMPACT_FORCE_PERCENT`, 75) which aionrs autocompact does
/// not consult.
const AUTOCOMPACT_HARD_CAP_PERCENT: u8 = 75;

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
    } else if compact.autocompact_threshold_pct.is_none() {
        // Keep the effective trigger at min(window - reserves, 75% window).
        // The reserve formula exceeds 75% once the window is larger than
        // reserves / 25% (132K with the default 33K reserves); switch to the
        // percentage mode there so a 1M window compacts at 750K, not 967K.
        // An explicit aionrs config pct is left untouched as a user override.
        let reserved_threshold = window - declared_floor;
        let capped_threshold = window.saturating_mul(AUTOCOMPACT_HARD_CAP_PERCENT as usize) / 100;
        if reserved_threshold > capped_threshold {
            compact.autocompact_threshold_pct = Some(AUTOCOMPACT_HARD_CAP_PERCENT);
        }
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

/// Effective autocompact trigger in tokens for the resolved engine config.
///
/// Mirrors aionrs' own formula: `window * autocompact_threshold_pct / 100` when
/// a percentage override is set, otherwise `window - output_reserve -
/// autocompact_buffer`.
pub(crate) fn effective_autocompact_threshold(compact: &CompactConfig) -> usize {
    match compact.autocompact_threshold_pct {
        Some(pct) => compact.context_window.saturating_mul(pct as usize) / 100,
        None => compact
            .context_window
            .saturating_sub(compact.output_reserve)
            .saturating_sub(compact.autocompact_buffer),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aion_agent::compact::auto::should_autocompact;

    fn default_compact() -> CompactConfig {
        CompactConfig::default()
    }

    fn threshold(compact: &CompactConfig) -> usize {
        effective_autocompact_threshold(compact)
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
        assert_eq!(threshold(&compact), 88_000);
        assert!(!should_autocompact(87_999, &compact));
        assert!(should_autocompact(88_000, &compact));
    }

    #[test]
    fn large_windows_cap_the_trigger_at_75_percent() {
        for (window, expected_threshold) in [(200_000usize, 150_000usize), (500_000, 375_000), (1_000_000, 750_000)] {
            let mut compact = default_compact();
            apply_context_window(&mut compact, Some(window as i64));
            assert_eq!(
                compact.autocompact_threshold_pct,
                Some(75),
                "window {window} must switch to the 75% hard cap"
            );
            assert_eq!(threshold(&compact), expected_threshold, "window {window}");
            assert!(!should_autocompact((expected_threshold - 1) as u64, &compact));
            assert!(should_autocompact(expected_threshold as u64, &compact));
            assert!(
                expected_threshold <= window - (compact.output_reserve + compact.autocompact_buffer),
                "window {window}: 75% cap must not exceed the reserve formula"
            );
        }
    }

    #[test]
    fn cap_boundary_keeps_the_reserve_formula_until_75_percent_is_smaller() {
        // With the default 33K reserves, window - reserves == 75% * window at 132K.
        let mut at_boundary = default_compact();
        apply_context_window(&mut at_boundary, Some(132_000));
        assert_eq!(at_boundary.autocompact_threshold_pct, None);
        assert_eq!(threshold(&at_boundary), 99_000);

        let mut above_boundary = default_compact();
        apply_context_window(&mut above_boundary, Some(132_001));
        assert_eq!(above_boundary.autocompact_threshold_pct, Some(75));
        assert_eq!(threshold(&above_boundary), 99_000);

        let mut above = default_compact();
        apply_context_window(&mut above, Some(133_000));
        assert_eq!(above.autocompact_threshold_pct, Some(75));
        assert_eq!(threshold(&above), 99_750);
    }

    #[test]
    fn null_limit_keeps_default_200k_and_167k_trigger() {
        let mut compact = default_compact();
        assert_eq!(apply_context_window(&mut compact, None), None);
        assert_eq!(compact.context_window, 200_000);
        assert_eq!(compact.autocompact_threshold_pct, None);
        assert_eq!(threshold(&compact), 167_000);
        assert!(!should_autocompact(166_999, &compact));
        assert!(should_autocompact(167_000, &compact));
    }

    #[test]
    fn explicit_config_pct_is_preserved_as_an_override() {
        let mut compact = default_compact();
        compact.autocompact_threshold_pct = Some(60);
        apply_context_window(&mut compact, Some(1_000_000));
        assert_eq!(
            compact.autocompact_threshold_pct,
            Some(60),
            "an explicit aionrs pct override must not be loosened to 75%"
        );
        assert_eq!(threshold(&compact), 600_000);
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

    #[test]
    fn effective_threshold_covers_121k_1m_and_tiny_windows() {
        let mut compact_121k = default_compact();
        apply_context_window(&mut compact_121k, Some(121_000));
        assert_eq!(effective_autocompact_threshold(&compact_121k), 88_000);

        let mut compact_1m = default_compact();
        apply_context_window(&mut compact_1m, Some(1_000_000));
        assert_eq!(effective_autocompact_threshold(&compact_1m), 750_000);

        let mut tiny = default_compact();
        apply_context_window(&mut tiny, Some(10_000));
        assert_eq!(effective_autocompact_threshold(&tiny), 5_000, "tiny windows pin 50%");
    }

    #[test]
    fn effective_threshold_without_provider_limit_uses_resolved_defaults() {
        let mut compact = default_compact();
        assert_eq!(apply_context_window(&mut compact, None), None);
        assert_eq!(effective_autocompact_threshold(&compact), 167_000);
    }

    #[test]
    fn effective_threshold_preserves_explicit_percentage_override() {
        let mut compact = default_compact();
        compact.autocompact_threshold_pct = Some(60);
        apply_context_window(&mut compact, Some(1_000_000));
        assert_eq!(effective_autocompact_threshold(&compact), 600_000);
    }
}
