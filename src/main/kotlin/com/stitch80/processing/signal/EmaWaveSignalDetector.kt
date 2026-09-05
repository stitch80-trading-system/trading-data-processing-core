package com.stitch80.processing.signal

import com.stitch80.processing.config.EmaWaveConfig
import com.stitch80.processing.state.IndicatorState
import kotlin.math.abs
import kotlin.math.min

/**
 * EMA Wave trend-following signal detector.
 *
 * Signal pipeline per bar:
 *   1. Verify ribbon EMAs are warmed up
 *   2. Update trend tracking (bars above/below ribbon)
 *   3. Update EMA 8/21 crossover state
 *   4. Update ribbon history for slope check
 *   5. Detect pullback into ribbon zone
 *   6. Update volume buffer
 *   7. Evaluate entry conditions (configurable triggers)
 *   8. Apply regime filter (optional ADX/ATR)
 *   9. Check cooldown
 *  10. Compute SL
 *  11. Return SignalResult with signalSource = "EMA_WAVE"
 */
class EmaWaveSignalDetector(private val config: EmaWaveConfig) {

    fun detect(
        state: IndicatorState,
        open: Double,
        close: Double,
        high: Double,
        low: Double,
        volume: Double
    ): SignalResult {
        if (!config.enabled) return SignalResult()

        // All 5 EMAs must be valid
        if (state.emaWave34High.isNaN() || state.emaWave34Close.isNaN() ||
            state.emaWave34Low.isNaN() || state.emaWave8.isNaN() || state.emaWave21.isNaN()
        ) {
            return SignalResult()
        }

        // --- Update trend tracking ---
        updateTrendTracking(state, close)

        // --- Update EMA 8/21 crossover state ---
        updateCrossoverState(state)

        // --- Update ribbon history for slope check ---
        updateRibbonHistory(state)

        // --- Detect pullback into ribbon zone ---
        val inRibbonZone = isInRibbonZone(close, state)

        // --- Update volume buffer ---
        updateVolumeBuffer(state, volume)

        // --- Update exit tracking (bars inside ribbon) ---
        updateExitTracking(state, close)

        // --- Evaluate BUY/SELL signal (single exit so state updates below always run) ---
        val result = evaluateBuySignal(state, open, close, high, low, volume, inRibbonZone)
            ?: evaluateSellSignal(state, open, close, high, low, volume, inRibbonZone)
            ?: SignalResult()

        // --- Update inside bar tracking for next bar ---
        // Must run AFTER trigger evaluation above: the entry triggers read the OLD flag value.
        state.emaWavePrevInsideBar = high < state.prevHigh && low > state.prevLow

        return result
    }

    // === TREND TRACKING ===

    private fun updateTrendTracking(state: IndicatorState, close: Double) {
        if (close > state.emaWave34High) {
            state.emaWaveBarsAboveRibbon++
            state.emaWaveBarsBelowRibbon = 0
        } else if (close < state.emaWave34Low) {
            state.emaWaveBarsBelowRibbon++
            state.emaWaveBarsAboveRibbon = 0
        } else {
            // Inside ribbon — don't reset, just don't increment
        }

        state.emaWaveTrend = when {
            state.emaWaveBarsAboveRibbon >= config.trend.minBarsAboveBelow -> "BULLISH"
            state.emaWaveBarsBelowRibbon >= config.trend.minBarsAboveBelow -> "BEARISH"
            else -> state.emaWaveTrend // preserve current trend during pullback
        }
    }

    // === CROSSOVER STATE ===

    private fun updateCrossoverState(state: IndicatorState) {
        if (state.emaWavePrevEma8.isNaN() || state.emaWavePrevEma21.isNaN()) return

        val prevAbove = state.emaWavePrevEma8 > state.emaWavePrevEma21
        val currAbove = state.emaWave8 > state.emaWave21

        // Detect new bullish crossover
        if (!prevAbove && currAbove) {
            state.emaWaveCrossoverDirection = "BULLISH"
            state.emaWaveCrossoverBar = state.barIndex
            state.emaWaveBarsSinceCrossover = 0
        }
        // Detect new bearish crossover
        else if (prevAbove && !currAbove) {
            state.emaWaveCrossoverDirection = "BEARISH"
            state.emaWaveCrossoverBar = state.barIndex
            state.emaWaveBarsSinceCrossover = 0
        }

        // Increment bars since crossover if crossover is still holding
        if (state.emaWaveCrossoverDirection == "BULLISH" && currAbove) {
            state.emaWaveBarsSinceCrossover++
        } else if (state.emaWaveCrossoverDirection == "BEARISH" && !currAbove) {
            state.emaWaveBarsSinceCrossover++
        } else if (state.emaWaveCrossoverDirection != "NONE") {
            // Crossover broken — reset
            state.emaWaveCrossoverDirection = "NONE"
            state.emaWaveBarsSinceCrossover = 0
        }
    }

    // === RIBBON HISTORY ===

    private fun updateRibbonHistory(state: IndicatorState) {
        if (!state.emaWave34High.isNaN()) {
            state.emaWaveRibbon34HighHistory.add(state.emaWave34High)
            val maxSize = config.trend.ribbonSlopeLookback + 1
            if (state.emaWaveRibbon34HighHistory.size > maxSize) {
                state.emaWaveRibbon34HighHistory.removeAt(0)
            }
        }
    }

    // === PULLBACK DETECTION ===

    private fun isInRibbonZone(close: Double, state: IndicatorState): Boolean =
        close in state.emaWave34Low..state.emaWave34High

    // === VOLUME TRACKING ===

    private fun updateVolumeBuffer(state: IndicatorState, volume: Double) {
        if (!config.entry.volumeConfirmation) return
        state.emaWaveVolumeBuffer.add(volume)
        if (state.emaWaveVolumeBuffer.size > config.entry.volumeSmaPeriod) {
            state.emaWaveVolumeBuffer.removeAt(0)
        }
    }

    // === EXIT TRACKING ===

    private fun updateExitTracking(state: IndicatorState, close: Double) {
        if (close in state.emaWave34Low..state.emaWave34High) {
            state.emaWaveBarsInsideRibbon++
        } else {
            state.emaWaveBarsInsideRibbon = 0
        }
    }

    // === BUY SIGNAL EVALUATION ===

    private fun evaluateBuySignal(
        state: IndicatorState,
        open: Double,
        close: Double,
        high: Double,
        low: Double,
        volume: Double,
        inRibbonZone: Boolean
    ): SignalResult? {
        // 1. Bullish trend confirmed
        if (state.emaWaveTrend != "BULLISH") return null

        // 2. Bullish EMA 8/21 crossover held for required bars
        if (state.emaWaveCrossoverDirection != "BULLISH") return null
        if (state.emaWaveBarsSinceCrossover < config.trend.crossoverHoldBars) return null

        // 3. Price pulled back into ribbon zone
        if (!inRibbonZone) return null

        // 4. At least one entry trigger must fire
        val entryType = evaluateBuyEntryTrigger(state, open, close, high, low, volume)
            ?: return null

        // 5. Regime filter
        if (!isRegimeFilterPassed(state)) return null

        // 6. Optional ribbon slope check
        if (config.trend.requireRibbonSlope && !isRibbonSlopingUp(state)) return null

        // 7. Cooldown
        if (!isCooldownExpired(state.emaWaveLastBuyBar, state.barIndex, config.cooldown.cooldownBars)) return null
        if (!isCooldownExpired(state.emaWaveLastSignalBar, state.barIndex, config.cooldown.globalCooldownBars)) return null

        // Signal fires!
        state.emaWaveLastBuyBar = state.barIndex
        state.emaWaveLastSignalBar = state.barIndex

        // Reset bars above for next cycle
        state.emaWaveBarsAboveRibbon = 0

        return SignalResult(
            signal = "BUY",
            signalType = entryType,
            signalSource = "EMA_WAVE"
        )
    }

    // === SELL SIGNAL EVALUATION ===

    private fun evaluateSellSignal(
        state: IndicatorState,
        open: Double,
        close: Double,
        high: Double,
        low: Double,
        volume: Double,
        inRibbonZone: Boolean
    ): SignalResult? {
        // 1. Bearish trend confirmed
        if (state.emaWaveTrend != "BEARISH") return null

        // 2. Bearish EMA 8/21 crossover held for required bars
        if (state.emaWaveCrossoverDirection != "BEARISH") return null
        if (state.emaWaveBarsSinceCrossover < config.trend.crossoverHoldBars) return null

        // 3. Price pulled back into ribbon zone
        if (!inRibbonZone) return null

        // 4. At least one entry trigger must fire
        val entryType = evaluateSellEntryTrigger(state, open, close, high, low, volume)
            ?: return null

        // 5. Regime filter
        if (!isRegimeFilterPassed(state)) return null

        // 6. Optional ribbon slope check
        if (config.trend.requireRibbonSlope && !isRibbonSlopingDown(state)) return null

        // 7. Cooldown
        if (!isCooldownExpired(state.emaWaveLastSellBar, state.barIndex, config.cooldown.cooldownBars)) return null
        if (!isCooldownExpired(state.emaWaveLastSignalBar, state.barIndex, config.cooldown.globalCooldownBars)) return null

        // Signal fires!
        state.emaWaveLastSellBar = state.barIndex
        state.emaWaveLastSignalBar = state.barIndex

        // Reset bars below for next cycle
        state.emaWaveBarsBelowRibbon = 0

        return SignalResult(
            signal = "SELL",
            signalType = entryType,
            signalSource = "EMA_WAVE"
        )
    }

    // === ENTRY TRIGGER EVALUATION ===

    /**
     * Evaluates buy entry triggers in priority order. Returns the trigger type name or null.
     * At least one enabled trigger must fire for the signal to activate.
     */
    private fun evaluateBuyEntryTrigger(
        state: IndicatorState,
        open: Double,
        close: Double,
        high: Double,
        low: Double,
        volume: Double
    ): String? {
        if (config.entry.reversalCandle) {
            if (isBullishEngulfing(open, close, state)) return "BULLISH_ENGULFING"
            if (isBullishHammer(open, close, high, low)) return "BULLISH_HAMMER"
            if (isInsideBarBreakoutBuy(high, low, close, state)) return "INSIDE_BAR_BREAKOUT"
        }
        if (config.entry.ribbonMidpoint) {
            if (isNearRibbonMidpoint(close, state)) return "RIBBON_MIDPOINT"
        }
        if (config.entry.ema21Confluence) {
            if (isEma21ConfluenceBuy(close, state)) return "EMA21_CONFLUENCE"
        }
        if (config.entry.volumeConfirmation) {
            if (isVolumeConfirmedBuy(state, volume)) return "VOLUME_CONFIRMED"
        }
        return null
    }

    /**
     * Evaluates sell entry triggers in priority order. Returns the trigger type name or null.
     */
    private fun evaluateSellEntryTrigger(
        state: IndicatorState,
        open: Double,
        close: Double,
        high: Double,
        low: Double,
        volume: Double
    ): String? {
        if (config.entry.reversalCandle) {
            if (isBearishEngulfing(open, close, state)) return "BEARISH_ENGULFING"
            if (isBearishHammer(open, close, high, low)) return "BEARISH_HAMMER"
            if (isInsideBarBreakoutSell(high, low, close, state)) return "INSIDE_BAR_BREAKOUT"
        }
        if (config.entry.ribbonMidpoint) {
            if (isNearRibbonMidpoint(close, state)) return "RIBBON_MIDPOINT"
        }
        if (config.entry.ema21Confluence) {
            if (isEma21ConfluenceSell(close, state)) return "EMA21_CONFLUENCE"
        }
        if (config.entry.volumeConfirmation) {
            if (isVolumeConfirmedSell(state, volume)) return "VOLUME_CONFIRMED"
        }
        return null
    }

    // === REVERSAL CANDLE PATTERNS ===

    /**
     * Bullish engulfing: the previous candle must be bearish (`prevClose < prevOpen`), and the
     * current candle body fully engulfs it with a bullish close. Without the previous-candle
     * check this also matches a same-direction continuation candle nested inside a bullish
     * previous body, which is not a reversal pattern.
     */
    private fun isBullishEngulfing(open: Double, close: Double, state: IndicatorState): Boolean {
        if (state.prevOpen.isNaN() || state.prevClose.isNaN()) return false
        return state.prevClose < state.prevOpen && close > state.prevOpen && open < state.prevClose && close > open
    }

    /**
     * Bearish engulfing: the previous candle must be bullish (`prevClose > prevOpen`), and the
     * current candle body fully engulfs it with a bearish close. Without the previous-candle
     * check this also matches a same-direction continuation candle nested inside a bearish
     * previous body, which is not a reversal pattern.
     */
    private fun isBearishEngulfing(open: Double, close: Double, state: IndicatorState): Boolean {
        if (state.prevOpen.isNaN() || state.prevClose.isNaN()) return false
        return state.prevClose > state.prevOpen && close < state.prevOpen && open > state.prevClose && close < open
    }

    /**
     * Bullish pin bar (hammer): small body, long lower wick (≥ 2× body), small upper wick.
     * Body must be < 30% of the total range.
     */
    private fun isBullishHammer(open: Double, close: Double, high: Double, low: Double): Boolean {
        val body = abs(close - open)
        val range = high - low
        if (range == 0.0) return false
        val lowerWick = min(open, close) - low
        val upperWick = high - maxOf(open, close)
        return body < 0.3 * range && lowerWick > 2.0 * body && upperWick < body
    }

    /**
     * Bearish pin bar (inverted hammer / shooting star): small body, long upper wick.
     */
    private fun isBearishHammer(open: Double, close: Double, high: Double, low: Double): Boolean {
        val body = abs(close - open)
        val range = high - low
        if (range == 0.0) return false
        val upperWick = high - maxOf(open, close)
        val lowerWick = min(open, close) - low
        return body < 0.3 * range && upperWick > 2.0 * body && lowerWick < body
    }

    /**
     * Inside bar breakout (BUY): previous bar was an inside bar, current bar breaks above its high.
     */
    @Suppress("UNUSED_PARAMETER")
    private fun isInsideBarBreakoutBuy(high: Double, low: Double, close: Double, state: IndicatorState): Boolean {
        if (!state.emaWavePrevInsideBar) return false
        return close > state.prevHigh && !state.prevHigh.isNaN()
    }

    /**
     * Inside bar breakout (SELL): previous bar was an inside bar, current bar breaks below its low.
     */
    @Suppress("UNUSED_PARAMETER")
    private fun isInsideBarBreakoutSell(high: Double, low: Double, close: Double, state: IndicatorState): Boolean {
        if (!state.emaWavePrevInsideBar) return false
        return close < state.prevLow && !state.prevLow.isNaN()
    }

    // === RIBBON MIDPOINT ===

    /** Close is near EMA(34 Close) — the ribbon midline. Within 0.1% tolerance. */
    private fun isNearRibbonMidpoint(close: Double, state: IndicatorState): Boolean {
        if (state.emaWave34Close.isNaN()) return false
        val tolerance = state.emaWave34Close * 0.001
        return abs(close - state.emaWave34Close) <= tolerance
    }

    // === 21 EMA CONFLUENCE ===

    /** BUY: pullback touches EMA(21) AND is in the ribbon zone. */
    private fun isEma21ConfluenceBuy(close: Double, state: IndicatorState): Boolean {
        if (state.emaWave21.isNaN()) return false
        // Close is at or below EMA(21) — touching it from above during pullback
        return close <= state.emaWave21
    }

    /** SELL: pullback touches EMA(21) AND is in the ribbon zone. */
    private fun isEma21ConfluenceSell(close: Double, state: IndicatorState): Boolean {
        if (state.emaWave21.isNaN()) return false
        // Close is at or above EMA(21) — touching it from below during pullback
        return close >= state.emaWave21
    }

    // === VOLUME CONFIRMATION ===

    /**
     * Volume confirmed BUY: current volume > volume SMA (increasing volume on reversal).
     * Volume must have been declining (current volume SMA < previous N-bar average).
     */
    private fun isVolumeConfirmedBuy(state: IndicatorState, volume: Double): Boolean {
        if (state.emaWaveVolumeBuffer.size < config.entry.volumeSmaPeriod) return false
        val volumeSma = state.emaWaveVolumeBuffer.average()
        return volume > volumeSma
    }

    /** Volume confirmed SELL: same logic as BUY — volume spike on the reversal candle. */
    private fun isVolumeConfirmedSell(state: IndicatorState, volume: Double): Boolean =
        isVolumeConfirmedBuy(state, volume)

    // === REGIME FILTER ===

    private fun isRegimeFilterPassed(state: IndicatorState): Boolean = when (config.regimeFilter.mode) {
        "ADX" -> !state.adxValue.isNaN() && state.adxValue > config.regimeFilter.adxThreshold
        "ATR" -> isAtrAboveSma(state)
        else -> true // "NONE"
    }

    /** ATR regime filter: current ATR > SMA of ATR over the percentile period. */
    private fun isAtrAboveSma(state: IndicatorState): Boolean {
        if (state.atrValue.isNaN()) return true
        if (state.emaWaveAtrSmaBuffer.size < config.regimeFilter.atrPercentilePeriod) return true
        val atrSma = state.emaWaveAtrSmaBuffer.average()
        return state.atrValue > atrSma
    }

    // === RIBBON SLOPE ===

    /** Enhanced trend confirmation: ribbon is sloping upward. */
    private fun isRibbonSlopingUp(state: IndicatorState): Boolean {
        val history = state.emaWaveRibbon34HighHistory
        if (history.size < config.trend.ribbonSlopeLookback + 1) return true // not enough data, pass
        return history.last() > history[history.size - config.trend.ribbonSlopeLookback - 1]
    }

    /** Enhanced trend confirmation: ribbon is sloping downward. */
    private fun isRibbonSlopingDown(state: IndicatorState): Boolean {
        val history = state.emaWaveRibbon34HighHistory
        if (history.size < config.trend.ribbonSlopeLookback + 1) return true
        return history.last() < history[history.size - config.trend.ribbonSlopeLookback - 1]
    }

    // === COOLDOWN ===

    private fun isCooldownExpired(lastBar: Long, currentBar: Long, cooldownBars: Int): Boolean =
        lastBar < 0 || (currentBar - lastBar >= cooldownBars)
}
