package com.stitch80.processing.indicator

import com.stitch80.processing.config.AoConfig
import com.stitch80.processing.state.IndicatorState

/**
 * Awesome Oscillator calculator.
 *
 * Pine Script equivalent:
 *   ao = ta.sma(hl2, 5) - ta.sma(hl2, 34)
 *
 * Uses a single bounded buffer of hl2 (midpoint) values.
 * The fast SMA is computed from the last [fastLength] values,
 * and the slow SMA from the last [slowLength] values.
 */
class AoCalculator(private val config: AoConfig) {

    fun calculate(high: Double, low: Double, state: IndicatorState) {
        state.aoPrevValue = state.aoValue

        val hl2 = (high + low) / 2.0

        // Buffer must hold at least slowLength values
        state.aoHl2Buffer.add(hl2)
        if (state.aoHl2Buffer.size > config.slowLength) {
            state.aoHl2Buffer.removeAt(0)
        }

        // Need slowLength values to compute AO
        if (state.aoHl2Buffer.size < config.slowLength) return

        val slowSma = state.aoHl2Buffer.average()
        val fastSma = state.aoHl2Buffer
            .takeLast(config.fastLength)
            .average()

        state.aoValue = fastSma - slowSma
    }
}
