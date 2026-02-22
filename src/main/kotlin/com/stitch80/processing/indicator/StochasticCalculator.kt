package com.stitch80.processing.indicator

import com.stitch80.processing.config.StochasticConfig
import com.stitch80.processing.state.IndicatorState

/**
 * Stochastic Oscillator calculator.
 *
 * Pine Script equivalent:
 *   ll = ta.lowest(low, stochKLen)
 *   hh = ta.highest(high, stochKLen)
 *   kRaw = (hh - ll) != 0 ? 100.0 * (close - ll) / (hh - ll) : 50.0
 *   k = ta.sma(kRaw, stochSmooth)
 *   d = ta.sma(k, stochDLen)
 *
 * Uses count-based bounded buffers for highs, lows, kRaw values, and K values.
 */
class StochasticCalculator(private val config: StochasticConfig) {

    fun calculate(high: Double, low: Double, close: Double, state: IndicatorState) {
        // Store previous values before computing new ones
        state.stochPrevK = state.stochK
        state.stochPrevD = state.stochD

        // Add to bounded buffers
        addToBoundedBuffer(state.stochHighs, high, config.kLength)
        addToBoundedBuffer(state.stochLows, low, config.kLength)

        // Need at least kLength candles for stochastic
        if (state.stochHighs.size < config.kLength) return

        // Compute raw %K
        val hh = state.stochHighs.max()
        val ll = state.stochLows.min()
        val kRaw = if (hh - ll != 0.0) 100.0 * (close - ll) / (hh - ll) else 50.0

        // Smooth kRaw with SMA → K
        addToBoundedBuffer(state.stochKRawBuffer, kRaw, config.smooth)
        if (state.stochKRawBuffer.size < config.smooth) return

        val k = state.stochKRawBuffer.average()
        state.stochK = k

        // Smooth K with SMA → D
        addToBoundedBuffer(state.stochKBuffer, k, config.dLength)
        if (state.stochKBuffer.size < config.dLength) return

        state.stochD = state.stochKBuffer.average()
    }

    private fun addToBoundedBuffer(buffer: MutableList<Double>, value: Double, maxSize: Int) {
        buffer.add(value)
        if (buffer.size > maxSize) {
            buffer.removeAt(0)
        }
    }
}
