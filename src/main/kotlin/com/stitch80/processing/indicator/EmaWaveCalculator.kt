package com.stitch80.processing.indicator

import com.stitch80.processing.config.EmaWaveRibbonConfig
import com.stitch80.processing.state.IndicatorState

/**
 * EMA Wave ribbon calculator:
 * - EMA(ribbonPeriod) on High, Close, Low — 3 ribbon EMAs forming the wave channel
 * - EMA(signalFastPeriod) and EMA(signalSlowPeriod) on Close — signal EMAs for crossover
 *
 * Uses SMA seed for the first N bars per EMA, then switches to recursive EMA.
 *
 * If the persisted state was built with a different period than the configured one, that EMA
 * is seeded again from scratch and the signal detection state is cleared.
 */
class EmaWaveCalculator(private val config: EmaWaveRibbonConfig) {

    private val kRibbon = 2.0 / (config.ribbonPeriod + 1)
    private val kFast = 2.0 / (config.signalFastPeriod + 1)
    private val kSlow = 2.0 / (config.signalSlowPeriod + 1)

    fun calculate(high: Double, close: Double, low: Double, state: IndicatorState) {
        reseedChangedPeriods(state)
        state.emaWaveWarmupCount++
        val ribbonBars = state.emaWaveWarmupCount - state.emaWaveRibbonSeedStart
        val fastBars = state.emaWaveWarmupCount - state.emaWaveFastSeedStart
        val slowBars = state.emaWaveWarmupCount - state.emaWaveSlowSeedStart

        // Accumulate sums for SMA seed
        state.emaWaveSum34High += high
        state.emaWaveSum34Close += close
        state.emaWaveSum34Low += low
        state.emaWaveSum8 += close
        state.emaWaveSum21 += close

        // EMA(ribbonPeriod) on High
        state.emaWave34High = computeSingleEma(
            value = high,
            currentEma = state.emaWave34High,
            sum = state.emaWaveSum34High,
            period = config.ribbonPeriod,
            k = kRibbon,
            warmupCount = ribbonBars
        )

        // EMA(ribbonPeriod) on Close
        state.emaWave34Close = computeSingleEma(
            value = close,
            currentEma = state.emaWave34Close,
            sum = state.emaWaveSum34Close,
            period = config.ribbonPeriod,
            k = kRibbon,
            warmupCount = ribbonBars
        )

        // EMA(ribbonPeriod) on Low
        state.emaWave34Low = computeSingleEma(
            value = low,
            currentEma = state.emaWave34Low,
            sum = state.emaWaveSum34Low,
            period = config.ribbonPeriod,
            k = kRibbon,
            warmupCount = ribbonBars
        )

        // EMA(signalFastPeriod) on Close
        state.emaWave8 = computeSingleEma(
            value = close,
            currentEma = state.emaWave8,
            sum = state.emaWaveSum8,
            period = config.signalFastPeriod,
            k = kFast,
            warmupCount = fastBars
        )

        // EMA(signalSlowPeriod) on Close
        state.emaWave21 = computeSingleEma(
            value = close,
            currentEma = state.emaWave21,
            sum = state.emaWaveSum21,
            period = config.signalSlowPeriod,
            k = kSlow,
            warmupCount = slowBars
        )
    }

    private fun reseedChangedPeriods(state: IndicatorState) {
        val seen = state.emaWaveWarmupCount
        var reseeded = false

        if (needsReseed(state.emaWaveRibbonPeriod, config.ribbonPeriod, state.emaWave34High,
                seen - state.emaWaveRibbonSeedStart)
        ) {
            state.emaWaveRibbonSeedStart = seen
            state.emaWave34High = Double.NaN
            state.emaWave34Close = Double.NaN
            state.emaWave34Low = Double.NaN
            state.emaWaveSum34High = 0.0
            state.emaWaveSum34Close = 0.0
            state.emaWaveSum34Low = 0.0
            reseeded = true
        }
        if (needsReseed(state.emaWaveFastPeriod, config.signalFastPeriod, state.emaWave8,
                seen - state.emaWaveFastSeedStart)
        ) {
            state.emaWaveFastSeedStart = seen
            state.emaWave8 = Double.NaN
            state.emaWaveSum8 = 0.0
            reseeded = true
        }
        if (needsReseed(state.emaWaveSlowPeriod, config.signalSlowPeriod, state.emaWave21,
                seen - state.emaWaveSlowSeedStart)
        ) {
            state.emaWaveSlowSeedStart = seen
            state.emaWave21 = Double.NaN
            state.emaWaveSum21 = 0.0
            reseeded = true
        }
        // Signal detection pauses while any EMA warms up, so everything it tracks from bar to bar
        // would be stale on resume, whichever EMA caused the pause.
        if (reseeded) resetDetectionState(state)

        state.emaWaveRibbonPeriod = config.ribbonPeriod
        state.emaWaveFastPeriod = config.signalFastPeriod
        state.emaWaveSlowPeriod = config.signalSlowPeriod
    }

    private fun resetDetectionState(state: IndicatorState) {
        state.emaWaveBarsAboveRibbon = 0
        state.emaWaveBarsBelowRibbon = 0
        state.emaWaveBarsInsideRibbon = 0
        state.emaWaveTrend = "NONE"
        state.emaWaveRibbon34HighHistory.clear()
        state.emaWavePrevEma8 = Double.NaN
        state.emaWavePrevEma21 = Double.NaN
        state.emaWaveCrossoverDirection = "NONE"
        state.emaWaveCrossoverBar = -1
        state.emaWaveBarsSinceCrossover = 0
        state.emaWavePrevInsideBar = false
    }

    /**
     * State that records no period can only be recognised as stale when the EMA is still empty
     * although it has seen enough bars to be seeded.
     */
    private fun needsReseed(storedPeriod: Int, period: Int, ema: Double, bars: Int): Boolean =
        if (storedPeriod == 0) ema.isNaN() && bars >= period else storedPeriod != period

    /**
     * Computes a single EMA value using SMA-seeding, then recursive EMA.
     * Returns the updated EMA value (or unchanged if not yet warmed up).
     */
    private fun computeSingleEma(
        value: Double,
        currentEma: Double,
        sum: Double,
        period: Int,
        k: Double,
        warmupCount: Int
    ): Double {
        return if (warmupCount == period && currentEma.isNaN()) {
            // Seed with SMA
            sum / period
        } else if (warmupCount > period || !currentEma.isNaN()) {
            // Recursive EMA
            value * k + currentEma * (1 - k)
        } else {
            currentEma
        }
    }
}
