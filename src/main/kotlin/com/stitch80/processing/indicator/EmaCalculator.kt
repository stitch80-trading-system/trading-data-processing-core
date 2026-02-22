package com.stitch80.processing.indicator

import com.stitch80.processing.config.EmaConfig
import com.stitch80.processing.state.IndicatorState

/**
 * EMA (Exponential Moving Average) calculator for two periods (short and long).
 *
 * Pine Script equivalent:
 *   ema20 = ta.ema(close, 20)
 *   ema50 = ta.ema(close, 50)
 *
 * Uses SMA as seed for the first N bars, then switches to recursive EMA.
 */
class EmaCalculator(private val config: EmaConfig) {

    private val kShort = 2.0 / (config.shortPeriod + 1)
    private val kLong = 2.0 / (config.longPeriod + 1)

    fun calculate(close: Double, state: IndicatorState) {
        state.emaWarmupCount++

        // Accumulate for SMA seed
        state.emaSumShort += close
        state.emaSumLong += close

        // Short EMA
        if (state.emaWarmupCount == config.shortPeriod && state.ema20.isNaN()) {
            // Seed with SMA
            state.ema20 = state.emaSumShort / config.shortPeriod
        } else if (state.emaWarmupCount > config.shortPeriod || !state.ema20.isNaN()) {
            // Recursive EMA
            state.ema20 = close * kShort + state.ema20 * (1 - kShort)
        }

        // Long EMA
        if (state.emaWarmupCount == config.longPeriod && state.ema50.isNaN()) {
            state.ema50 = state.emaSumLong / config.longPeriod
        } else if (state.emaWarmupCount > config.longPeriod || !state.ema50.isNaN()) {
            state.ema50 = close * kLong + state.ema50 * (1 - kLong)
        }
    }
}
