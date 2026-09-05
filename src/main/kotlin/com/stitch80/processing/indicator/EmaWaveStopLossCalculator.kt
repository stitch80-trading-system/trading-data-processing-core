package com.stitch80.processing.indicator

import com.stitch80.processing.config.EmaWaveStopLossConfig
import com.stitch80.processing.state.IndicatorState

/**
 * Computes EMA Wave initial stop-loss prices — one independent, pure function per strategy.
 *
 * Each function takes the full `(signal, entryPrice, state, config)` tuple and returns the
 * price that strategy would place, or null when it cannot produce one for this bar (e.g. ATR
 * not yet warmed up, or no confirmed swing pivot beyond the ribbon within the lookback). None of
 * the three early-returns out of a shared function anymore — that was the old
 * `computeEmaWaveStopLoss`, where an unavailable ATR_OFFSET (say) would `return` before
 * RECENT_SWING or RIBBON_OFFSET ever ran. Computing all three independently on every signal bar
 * is what lets a single engine run compare ATR_OFFSET vs RECENT_SWING vs RIBBON_OFFSET across
 * the whole universe, instead of three separate backfills.
 *
 * `entryPrice` is accepted by every function for a uniform signature even though none of the
 * current formulas use it — each anchors to the ribbon or a confirmed swing, not to the entry
 * price itself.
 */
object EmaWaveStopLossCalculator {

    /**
     * ATR_OFFSET: SL = EMA(34 Low) - atrMultiplier * ATR (BUY),
     *             SL = EMA(34 High) + atrMultiplier * ATR (SELL).
     * Null when ATR has not warmed up yet.
     */
    fun atrOffset(
        signal: String?,
        entryPrice: Double,
        state: IndicatorState,
        config: EmaWaveStopLossConfig
    ): Double? {
        val atr = state.atrValue
        if (atr.isNaN()) return null
        return when (signal) {
            "BUY" -> state.emaWave34Low - config.atrMultiplier * atr
            "SELL" -> state.emaWave34High + config.atrMultiplier * atr
            else -> null
        }
    }

    /**
     * RECENT_SWING: the most extreme CONFIRMED swing low/high beyond the ribbon, among the last
     * `swingLookback` confirmed pivots (see [EmaWaveSwingPivotDetector] — F11: this used to scan
     * raw, unconfirmed candles instead). Falls back to [atrOffset] when no confirmed pivot beyond
     * the ribbon exists within that lookback.
     */
    fun recentSwing(
        signal: String?,
        entryPrice: Double,
        state: IndicatorState,
        config: EmaWaveStopLossConfig
    ): Double? {
        val lookback = config.swingLookback
        return when (signal) {
            "BUY" -> state.emaWaveConfirmedSwingLows.takeLast(lookback)
                .filter { it.price < state.emaWave34Low }
                .minOfOrNull { it.price }
                ?: atrOffset(signal, entryPrice, state, config)

            "SELL" -> state.emaWaveConfirmedSwingHighs.takeLast(lookback)
                .filter { it.price > state.emaWave34High }
                .maxOfOrNull { it.price }
                ?: atrOffset(signal, entryPrice, state, config)

            else -> null
        }
    }

    /**
     * RIBBON_OFFSET: SL = EMA(34 Low) - ribbonOffsetMultiplier * ribbon_width (BUY),
     *                SL = EMA(34 High) + ribbonOffsetMultiplier * ribbon_width (SELL).
     */
    fun ribbonOffset(
        signal: String?,
        entryPrice: Double,
        state: IndicatorState,
        config: EmaWaveStopLossConfig
    ): Double? {
        val ribbonWidth = state.emaWave34High - state.emaWave34Low
        return when (signal) {
            "BUY" -> state.emaWave34Low - config.ribbonOffsetMultiplier * ribbonWidth
            "SELL" -> state.emaWave34High + config.ribbonOffsetMultiplier * ribbonWidth
            else -> null
        }
    }
}
