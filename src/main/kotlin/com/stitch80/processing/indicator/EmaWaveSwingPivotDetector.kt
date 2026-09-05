package com.stitch80.processing.indicator

import com.stitch80.processing.config.EmaWaveStopLossConfig
import com.stitch80.processing.state.EmaWaveSwingCandle
import com.stitch80.processing.state.EmaWaveSwingPivot
import com.stitch80.processing.state.IndicatorState

/**
 * Maintains EMA Wave's own confirmed swing-pivot history, used by the RECENT_SWING initial
 * stop-loss strategy (see [EmaWaveStopLossCalculator.recentSwing]).
 *
 * Defect F11: RECENT_SWING used to scan `state.pivotCandleBuffer`, a rolling window of the last
 * few RAW candles maintained by Divergence+Momentum's `PivotDetector` (constructed from
 * `signal.divergence` — a different strategy's config). "Nearest swing beyond the ribbon" was
 * really "extreme high/low among the last few raw candles beyond the ribbon" — those candles
 * were never confirmed as actual pivots. D+M is also slated for deletion, which would have
 * silently emptied that buffer forever and degraded RECENT_SWING to its ATR fallback on every
 * bar. This tracker is owned by EMA Wave, configured by `ema-wave.stop-loss`, and has nothing
 * to do with D+M or [com.stitch80.processing.divergence.PivotDetector].
 *
 * Confirmation rule: a bar is a **confirmed swing low** when its low is strictly lower than the
 * lows of the `swingConfirmBars` bars immediately before it AND the `swingConfirmBars` bars
 * immediately after it (mirror definition for a confirmed swing high, using highs). Confirmation
 * therefore always lags the pivot bar by `swingConfirmBars` bars — the most recent
 * `swingConfirmBars` bars fed to [detect] can never yet be confirmed, no matter how extreme
 * their high/low is.
 *
 * Reinterpretation of `swing-lookback`: before this fix it counted raw BARS back through
 * `pivotCandleBuffer`. Here it counts CONFIRMED PIVOTS back through
 * [IndicatorState.emaWaveConfirmedSwingLows] / [IndicatorState.emaWaveConfirmedSwingHighs] — see
 * [EmaWaveStopLossCalculator.recentSwing], which does that lookback and selection.
 */
class EmaWaveSwingPivotDetector(config: EmaWaveStopLossConfig) {

    private val confirmBars = config.swingConfirmBars
    private val windowSize = 2 * confirmBars + 1

    // Confirmed-pivot lists are capped at a small multiple of swing-lookback so this per-key
    // Kafka Streams state store entry cannot grow unbounded over a long-running symbol:interval.
    private val maxConfirmedPivots = (config.swingLookback * PIVOT_CAP_MULTIPLIER).coerceAtLeast(1)

    /**
     * Call this on every closed candle in the EMA Wave path, independent of whether a signal
     * fires on that bar.
     */
    fun detect(candle: EmaWaveSwingCandle, state: IndicatorState) {
        val window = state.emaWaveSwingCandleWindow
        window.add(candle)
        if (window.size > windowSize) {
            window.removeAt(0)
        }

        // Need a full window (confirmBars on each side) to confirm the center bar.
        if (window.size < windowSize) return

        val centerIdx = confirmBars
        val center = window[centerIdx]

        if (isConfirmedLow(window, centerIdx)) {
            state.emaWaveConfirmedSwingLows.add(EmaWaveSwingPivot(center.openTime, center.low))
            capList(state.emaWaveConfirmedSwingLows)
        }
        if (isConfirmedHigh(window, centerIdx)) {
            state.emaWaveConfirmedSwingHighs.add(EmaWaveSwingPivot(center.openTime, center.high))
            capList(state.emaWaveConfirmedSwingHighs)
        }
    }

    private fun isConfirmedLow(window: List<EmaWaveSwingCandle>, centerIdx: Int): Boolean {
        val centerLow = window[centerIdx].low
        for (i in window.indices) {
            if (i != centerIdx && window[i].low <= centerLow) return false
        }
        return true
    }

    private fun isConfirmedHigh(window: List<EmaWaveSwingCandle>, centerIdx: Int): Boolean {
        val centerHigh = window[centerIdx].high
        for (i in window.indices) {
            if (i != centerIdx && window[i].high >= centerHigh) return false
        }
        return true
    }

    private fun capList(list: MutableList<EmaWaveSwingPivot>) {
        while (list.size > maxConfirmedPivots) {
            list.removeAt(0)
        }
    }

    companion object {
        private const val PIVOT_CAP_MULTIPLIER = 3
    }
}
