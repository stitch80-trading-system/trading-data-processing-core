package com.stitch80.processing.indicator

import com.stitch80.processing.config.EmaWaveRibbonConfig
import com.stitch80.processing.state.IndicatorState

/**
 * EMA Wave ribbon calculator:
 * - EMA(ribbonPeriod) on High, Close, Low — 3 ribbon EMAs forming the wave channel
 * - EMA(signalFastPeriod) and EMA(signalSlowPeriod) on Close — signal EMAs for crossover
 *
 * Uses SMA seed for the first N bars per EMA, then switches to recursive EMA.
 * Warmup is completely separate from the existing EmaCalculator (different periods, different price inputs).
 */
class EmaWaveCalculator(private val config: EmaWaveRibbonConfig) {

    private val kRibbon = 2.0 / (config.ribbonPeriod + 1)
    private val kFast = 2.0 / (config.signalFastPeriod + 1)
    private val kSlow = 2.0 / (config.signalSlowPeriod + 1)

    fun calculate(high: Double, close: Double, low: Double, state: IndicatorState) {
        state.emaWaveWarmupCount++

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
            warmupCount = state.emaWaveWarmupCount
        )

        // EMA(ribbonPeriod) on Close
        state.emaWave34Close = computeSingleEma(
            value = close,
            currentEma = state.emaWave34Close,
            sum = state.emaWaveSum34Close,
            period = config.ribbonPeriod,
            k = kRibbon,
            warmupCount = state.emaWaveWarmupCount
        )

        // EMA(ribbonPeriod) on Low
        state.emaWave34Low = computeSingleEma(
            value = low,
            currentEma = state.emaWave34Low,
            sum = state.emaWaveSum34Low,
            period = config.ribbonPeriod,
            k = kRibbon,
            warmupCount = state.emaWaveWarmupCount
        )

        // EMA(signalFastPeriod) on Close
        state.emaWave8 = computeSingleEma(
            value = close,
            currentEma = state.emaWave8,
            sum = state.emaWaveSum8,
            period = config.signalFastPeriod,
            k = kFast,
            warmupCount = state.emaWaveWarmupCount
        )

        // EMA(signalSlowPeriod) on Close
        state.emaWave21 = computeSingleEma(
            value = close,
            currentEma = state.emaWave21,
            sum = state.emaWaveSum21,
            period = config.signalSlowPeriod,
            k = kSlow,
            warmupCount = state.emaWaveWarmupCount
        )
    }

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
