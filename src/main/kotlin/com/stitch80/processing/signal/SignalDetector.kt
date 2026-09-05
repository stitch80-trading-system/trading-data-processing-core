package com.stitch80.processing.signal

import com.stitch80.processing.config.SignalConfig
import com.stitch80.processing.divergence.DivergenceResult
import com.stitch80.processing.state.IndicatorState

/**
 * Trading signal detector implementing the full Pine Script signal logic:
 *   1. Setup phase: divergence and/or momentum triggers open a setup window
 *   2. AO confirmation: optional Awesome Oscillator filter
 *   3. Stochastic trigger: K/D crossover with direction confirmation
 *   4. Reversal confirmation: RSI momentum + price action filters
 *   5. Cooldown: prevents signal spam
 */
data class SignalResult(
    val signal: String? = null,        // "BUY", "SELL", or null
    val signalType: String? = null,    // "DIVERGENCE", "MOMENTUM", "HIDDEN_DIVERGENCE", "REVERSAL_CANDLE", etc.
    val signalSource: String? = null,  // "DIVERGENCE_MOMENTUM" or "EMA_WAVE"
    val slStrategy: String? = null,    // "NONE", "FIXED_PCT", "ATR", "TIME_DECAY", "ATR_OFFSET", etc.
    val slPct: Double? = null,         // Stop-loss distance as percentage
    val slPrice: Double? = null,       // Initial stop-loss price level
    val tp1Price: Double? = null,      // Take-profit level 1 (conservative)
    val tp2Price: Double? = null,      // Take-profit level 2 (standard)
    val tp3Price: Double? = null,      // Take-profit level 3 (extended)
    // EMA Wave only: what each of the three initial-SL strategies would place, computed
    // independently on every signal bar (regardless of which strategy is actually configured —
    // see EmaWaveStopLossCalculator) so a backtest can compare them without three engine runs.
    // Null when that strategy cannot produce a price for this bar.
    val ewSlAtrPrice: Double? = null,    // What ATR_OFFSET would place
    val ewSlAtrPct: Double? = null,
    val ewSlSwingPrice: Double? = null,  // What RECENT_SWING would place (post-F11-fix)
    val ewSlSwingPct: Double? = null,
    val ewSlRibbonPrice: Double? = null, // What RIBBON_OFFSET would place
    val ewSlRibbonPct: Double? = null
)

class SignalDetector(private val config: SignalConfig) {

    /** OHLC price bar passed through the signal evaluation pipeline. */
    private data class PriceBar(
        val open: Double,
        val close: Double,
        val high: Double,
        val low: Double
    )

    fun detect(
        state: IndicatorState,
        divergence: DivergenceResult,
        open: Double,
        close: Double,
        high: Double,
        low: Double
    ): SignalResult {
        val indicators = Indicators.from(state) ?: return SignalResult()
        val price = PriceBar(open, close, high, low)

        val trend = detectTrend(indicators)
        val triggers = evaluateTriggers(indicators, divergence, state, trend)

        updateSetupWindows(state, triggers)
        expireSetupWindows(state)

        return evaluateSignals(state, indicators, triggers, price)
    }

    // === EXTRACTED DATA HOLDERS ===

    private data class Indicators(
        val barIndex: Long,
        val rsi: Double,
        val stochK: Double,
        val stochD: Double,
        val prevK: Double,
        val prevD: Double,
        val ao: Double,
        val prevAo: Double,
        val ema20: Double,
        val ema50: Double
    ) {
        companion object {
            /** Returns null when required indicators are not yet computed. */
            fun from(state: IndicatorState): Indicators? {
                val rsi = state.rsiValue
                val stochK = state.stochK
                val stochD = state.stochD
                val prevK = state.stochPrevK
                val prevD = state.stochPrevD

                if (rsi.isNaN() || stochK.isNaN() || stochD.isNaN() || prevK.isNaN() || prevD.isNaN()) {
                    return null
                }

                return Indicators(
                    barIndex = state.barIndex,
                    rsi = rsi, stochK = stochK, stochD = stochD,
                    prevK = prevK, prevD = prevD,
                    ao = state.aoValue, prevAo = state.aoPrevValue,
                    ema20 = state.ema20, ema50 = state.ema50
                )
            }
        }
    }

    private data class Trend(val uptrend: Boolean, val downtrend: Boolean)

    private data class Triggers(
        val buyDiv: Boolean,
        val sellDiv: Boolean,
        val buyMomentum: Boolean,
        val sellMomentum: Boolean,
        val buySetup: Boolean,
        val sellSetup: Boolean,
        val buyTriggerType: String,   // "DIVERGENCE", "HIDDEN_DIVERGENCE", "MOMENTUM", or ""
        val sellTriggerType: String
    )

    // === PHASE 1: TREND DETECTION ===

    private fun detectTrend(ind: Indicators): Trend {
        val emaValid = !ind.ema20.isNaN() && !ind.ema50.isNaN()
        return Trend(
            uptrend = emaValid && ind.ema20 > ind.ema50,
            downtrend = emaValid && ind.ema20 < ind.ema50
        )
    }

    // === PHASE 2: TRIGGER EVALUATION ===

    private fun evaluateTriggers(
        ind: Indicators,
        divergence: DivergenceResult,
        state: IndicatorState,
        trend: Trend
    ): Triggers {
        val buyDiv = isDivergenceBuyTrigger(divergence, trend)
        val sellDiv = isDivergenceSellTrigger(divergence, trend)
        val buyMom = isMomentumBuyTrigger(ind.rsi, state)
        val sellMom = isMomentumSellTrigger(ind.rsi, state)

        return Triggers(
            buyDiv = buyDiv,
            sellDiv = sellDiv,
            buyMomentum = buyMom,
            sellMomentum = sellMom,
            buySetup = isSetupTriggered(buyDiv, buyMom),
            sellSetup = isSetupTriggered(sellDiv, sellMom),
            buyTriggerType = classifyTriggerType(divergence.bullishDivergence, divergence.hiddenBullishDivergence, buyMom),
            sellTriggerType = classifyTriggerType(divergence.bearishDivergence, divergence.hiddenBearishDivergence, sellMom)
        )
    }

    /** Classify which trigger type opened this setup (priority: regular div > hidden div > momentum). */
    private fun classifyTriggerType(regularDiv: Boolean, hiddenDiv: Boolean, momentum: Boolean): String = when {
        regularDiv -> "DIVERGENCE"
        hiddenDiv -> "HIDDEN_DIVERGENCE"
        momentum -> "MOMENTUM"
        else -> ""
    }

    private fun isDivergenceBuyTrigger(divergence: DivergenceResult, trend: Trend): Boolean =
        divergence.bullishDivergence ||
                (config.useHiddenDivergences && divergence.hiddenBullishDivergence && trend.uptrend)

    private fun isDivergenceSellTrigger(divergence: DivergenceResult, trend: Trend): Boolean =
        divergence.bearishDivergence ||
                (config.useHiddenDivergences && divergence.hiddenBearishDivergence && trend.downtrend)

    private fun isMomentumBuyTrigger(rsi: Double, state: IndicatorState): Boolean {
        val rsiHigh = if (state.rsiReboundBuffer.isNotEmpty()) state.rsiReboundBuffer.max() else rsi
        val rsiReboundBuy = rsi <= config.momentum.buyRsiRebound && rsiHigh > 60
        return rsi <= config.momentum.buyRsiMax || rsiReboundBuy
    }

    private fun isMomentumSellTrigger(rsi: Double, state: IndicatorState): Boolean {
        val rsiLow = if (state.rsiReboundBuffer.isNotEmpty()) state.rsiReboundBuffer.min() else rsi
        val rsiReboundSell = rsi >= config.momentum.sellRsiRebound && rsiLow < 40
        return rsi >= config.momentum.sellRsiMin || rsiReboundSell
    }

    private fun isSetupTriggered(divTrigger: Boolean, momentumTrigger: Boolean): Boolean =
        when (config.mode) {
            "Divergence Only" -> divTrigger
            "Momentum Only" -> momentumTrigger
            else -> divTrigger || momentumTrigger
        }

    // === PHASE 3: SETUP WINDOW MANAGEMENT ===

    private fun updateSetupWindows(state: IndicatorState, triggers: Triggers) {
        if (triggers.buySetup) {
            state.setupBuyStart = state.barIndex
            state.setupBuyExpiry = state.barIndex + config.divergence.validWindowBars
            state.aoSeenBuy = false
            state.setupBuyTrigger = triggers.buyTriggerType
        }
        if (triggers.sellSetup) {
            state.setupSellStart = state.barIndex
            state.setupSellExpiry = state.barIndex + config.divergence.validWindowBars
            state.aoSeenSell = false
            state.setupSellTrigger = triggers.sellTriggerType
        }
    }

    private fun expireSetupWindows(state: IndicatorState) {
        if (state.setupBuyExpiry >= 0 && state.barIndex > state.setupBuyExpiry) {
            resetBuySetup(state)
        }
        if (state.setupSellExpiry >= 0 && state.barIndex > state.setupSellExpiry) {
            resetSellSetup(state)
        }
    }

    // === PHASE 4: SIGNAL EVALUATION ===

    private fun evaluateSignals(
        state: IndicatorState,
        ind: Indicators,
        triggers: Triggers,
        price: PriceBar
    ): SignalResult {
        if (ind.ao.isNaN() || ind.prevAo.isNaN()) return SignalResult()

        updateAoZeroCrossFlags(state, ind)

        return checkBuySignal(state, ind, triggers, price)
            ?: checkSellSignal(state, ind, triggers, price)
            ?: SignalResult()
    }

    private fun updateAoZeroCrossFlags(state: IndicatorState, ind: Indicators) {
        if (config.aoConfirmation.mode != "ZeroCross") return

        val aoCrossUp = ind.prevAo <= 0 && ind.ao > 0
        val aoCrossDn = ind.prevAo >= 0 && ind.ao < 0

        if (state.setupBuyStart >= 0 && aoCrossUp && isWithinZeroCrossWindow(state.setupBuyStart, ind.barIndex)) {
            state.aoSeenBuy = true
        }
        if (state.setupSellStart >= 0 && aoCrossDn && isWithinZeroCrossWindow(state.setupSellStart, ind.barIndex)) {
            state.aoSeenSell = true
        }
    }

    private fun isWithinZeroCrossWindow(setupStart: Long, barIndex: Long): Boolean =
        barIndex - setupStart <= config.aoConfirmation.zeroCrossWindow

    private fun checkBuySignal(
        state: IndicatorState,
        ind: Indicators,
        triggers: Triggers,
        price: PriceBar
    ): SignalResult? {
        if (state.setupBuyStart < 0) return null
        if (!isEmaGapAcceptable(ind, isBuy = true)) return null
        if (!isAoConfirmed(ind.ao, ind.prevAo, isBuy = true, aoSeen = state.aoSeenBuy)) return null
        if (!isStochBuyTriggered(ind)) return null
        if (!isCooldownExpired(state.lastBuyBar, ind.barIndex)) return null
        if (!isGlobalCooldownExpired(state.lastSignalBar, ind.barIndex)) return null
        if (!isReversalConfirmedBuy(state, ind.rsi, triggers.buyDiv, triggers.buyMomentum, price)) return null

        val triggerType = state.setupBuyTrigger
        state.lastBuyBar = ind.barIndex
        state.lastSignalBar = ind.barIndex
        resetBuySetup(state)
        return SignalResult(signal = "BUY", signalType = triggerType, signalSource = "DIVERGENCE_MOMENTUM")
    }

    private fun checkSellSignal(
        state: IndicatorState,
        ind: Indicators,
        triggers: Triggers,
        price: PriceBar
    ): SignalResult? {
        if (state.setupSellStart < 0) return null
        if (!isEmaGapAcceptable(ind, isBuy = false)) return null
        if (!isAoConfirmed(ind.ao, ind.prevAo, isBuy = false, aoSeen = state.aoSeenSell)) return null
        if (!isStochSellTriggered(ind)) return null
        if (!isCooldownExpired(state.lastSellBar, ind.barIndex)) return null
        if (!isGlobalCooldownExpired(state.lastSignalBar, ind.barIndex)) return null
        if (!isReversalConfirmedSell(state, ind.rsi, triggers.sellDiv, triggers.sellMomentum, price)) return null

        val triggerType = state.setupSellTrigger
        state.lastSellBar = ind.barIndex
        state.lastSignalBar = ind.barIndex
        resetSellSetup(state)
        return SignalResult(signal = "SELL", signalType = triggerType, signalSource = "DIVERGENCE_MOMENTUM")
    }

    // === INDIVIDUAL CHECKS ===

    /**
     * EMA gap filter: blocks signals in extreme counter-trend conditions.
     * Gap = (ema20 - ema50) / ema50 * 100.
     * BUY blocked when gap < -maxEmaGapPct (strong bearish trend).
     * SELL blocked when gap > +maxEmaGapPct (strong bullish trend).
     * maxEmaGapPct = 0 disables the filter.
     */
    private fun isEmaGapAcceptable(ind: Indicators, isBuy: Boolean): Boolean {
        val maxGap = config.maxEmaGapPct
        if (maxGap <= 0.0) return true
        if (ind.ema20.isNaN() || ind.ema50.isNaN() || ind.ema50 == 0.0) return true
        val gapPct = (ind.ema20 - ind.ema50) / ind.ema50 * 100.0
        return if (isBuy) gapPct >= -maxGap else gapPct <= maxGap
    }

    private fun isAoConfirmed(ao: Double, prevAo: Double, isBuy: Boolean, aoSeen: Boolean): Boolean {
        if (!config.aoConfirmation.enabled) return true
        return if (config.aoConfirmation.mode == "Slope") {
            if (isBuy) ao > prevAo else ao < prevAo
        } else {
            aoSeen
        }
    }

    private fun isStochBuyTriggered(ind: Indicators): Boolean =
        ind.prevK <= ind.prevD && ind.stochK > ind.stochD &&
                ind.stochK < config.stochTrigger.buyKMax && ind.stochK > ind.prevK

    private fun isStochSellTriggered(ind: Indicators): Boolean =
        ind.prevK >= ind.prevD && ind.stochK < ind.stochD &&
                ind.stochK > config.stochTrigger.sellKMin && ind.stochK < ind.prevK

    private fun isCooldownExpired(lastSignalBar: Long, barIndex: Long): Boolean =
        lastSignalBar < 0 || (barIndex - lastSignalBar >= config.stochTrigger.cooldownBars)

    /** Cross-direction cooldown: minimum bars between ANY two signals regardless of direction. */
    private fun isGlobalCooldownExpired(lastSignalBar: Long, barIndex: Long): Boolean =
        lastSignalBar < 0 || (barIndex - lastSignalBar >= config.stochTrigger.globalCooldownBars)

    private fun isReversalConfirmedBuy(
        state: IndicatorState, rsi: Double,
        isDivTrigger: Boolean, isMomentumTrigger: Boolean,
        price: PriceBar
    ): Boolean {
        val rsiOk = isRsiConfirmBuy(rsi, state.prevRsi, state.prevPrevRsi)
        if (!rsiOk) return false
        val needsPriceConfirm = !isDivTrigger && isMomentumTrigger
        return !needsPriceConfirm || price.close > price.open || price.low > state.prevLow
    }

    private fun isReversalConfirmedSell(
        state: IndicatorState, rsi: Double,
        isDivTrigger: Boolean, isMomentumTrigger: Boolean,
        price: PriceBar
    ): Boolean {
        val rsiOk = isRsiConfirmSell(rsi, state.prevRsi, state.prevPrevRsi)
        if (!rsiOk) return false
        val needsPriceConfirm = !isDivTrigger && isMomentumTrigger
        return !needsPriceConfirm || price.close < price.open || price.high < state.prevHigh
    }

    private fun isRsiConfirmBuy(rsi: Double, prevRsi: Double, prevPrevRsi: Double): Boolean =
        !prevRsi.isNaN() && (rsi > prevRsi || (!prevPrevRsi.isNaN() && rsi > prevPrevRsi))

    private fun isRsiConfirmSell(rsi: Double, prevRsi: Double, prevPrevRsi: Double): Boolean =
        !prevRsi.isNaN() && (rsi < prevRsi || (!prevPrevRsi.isNaN() && rsi < prevPrevRsi))

    // === SETUP RESET & SIGNAL CLASSIFICATION ===

    private fun resetBuySetup(state: IndicatorState) {
        state.setupBuyStart = -1
        state.setupBuyExpiry = -1
        state.aoSeenBuy = false
        state.setupBuyTrigger = ""
    }

    private fun resetSellSetup(state: IndicatorState) {
        state.setupSellStart = -1
        state.setupSellExpiry = -1
        state.aoSeenSell = false
        state.setupSellTrigger = ""
    }
}
