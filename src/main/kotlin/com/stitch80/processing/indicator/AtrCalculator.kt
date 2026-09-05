package com.stitch80.processing.indicator

import com.stitch80.processing.config.AtrConfig
import com.stitch80.processing.state.IndicatorState
import kotlin.math.abs
import kotlin.math.max

/**
 * Average True Range (ATR) calculator using SMA-based smoothing.
 *
 * True Range = max(high - low, |high - prevClose|, |low - prevClose|)
 * ATR = SMA of True Range over [length] periods.
 *
 * Uses `state.prevClose` as the previous bar's close price — maintained by
 * IndicatorProcessor at end-of-bar, and NaN on the first bar for a symbol-interval.
 */
class AtrCalculator(private val config: AtrConfig) {

    fun calculate(high: Double, low: Double, state: IndicatorState) {
        // True Range: on the first bar we don't have a previous close,
        // so fall back to high - low (intrabar range).
        val prevClose = state.prevClose
        val tr = if (prevClose.isNaN()) {
            high - low
        } else {
            max(high - low, max(abs(high - prevClose), abs(low - prevClose)))
        }

        // Maintain rolling window of TR values
        state.atrTrBuffer.add(tr)
        if (state.atrTrBuffer.size > config.length) {
            state.atrTrBuffer.removeAt(0)
        }

        // Need [length] values to compute ATR
        if (state.atrTrBuffer.size < config.length) return

        state.atrValue = state.atrTrBuffer.average()
    }
}
