package com.stitch80.processing.indicator

import com.stitch80.processing.config.RsiConfig
import com.stitch80.processing.state.IndicatorState

/**
 * RSI (Relative Strength Index) calculator using Wilder's smoothing method.
 *
 * Pine Script equivalent:
 *   rsi = ta.rsi(close, rsiLen)
 *
 * Uses exponential smoothing of gains/losses (not SMA).
 * First [length] bars use SMA to seed, then switches to recursive smoothing.
 */
class RsiCalculator(private val config: RsiConfig) {

    fun calculate(close: Double, state: IndicatorState) {
        val prevClose = state.rsiPrevClose
        state.rsiPrevClose = close

        if (prevClose.isNaN()) {
            // First candle — no previous close to compare
            state.rsiWarmupCount = 1
            return
        }

        val change = close - prevClose
        val gain = if (change > 0) change else 0.0
        val loss = if (change < 0) -change else 0.0

        state.rsiWarmupCount++

        if (state.rsiWarmupCount <= config.length) {
            // Accumulating for initial SMA seed
            state.rsiAvgGain += gain
            state.rsiAvgLoss += loss

            if (state.rsiWarmupCount == config.length) {
                // Compute initial averages (SMA)
                state.rsiAvgGain /= config.length
                state.rsiAvgLoss /= config.length
                state.rsiValue = computeRsi(state.rsiAvgGain, state.rsiAvgLoss)
            }
        } else {
            // Wilder's smoothing (recursive)
            state.rsiAvgGain = (state.rsiAvgGain * (config.length - 1) + gain) / config.length
            state.rsiAvgLoss = (state.rsiAvgLoss * (config.length - 1) + loss) / config.length
            state.rsiValue = computeRsi(state.rsiAvgGain, state.rsiAvgLoss)
        }
    }

    private fun computeRsi(avgGain: Double, avgLoss: Double): Double {
        if (avgLoss == 0.0) return 100.0
        val rs = avgGain / avgLoss
        return 100.0 - (100.0 / (1.0 + rs))
    }
}
