package com.stitch80.processing.divergence

import com.stitch80.processing.config.DivergenceConfig
import com.stitch80.processing.state.CandleSnapshot
import com.stitch80.processing.state.IndicatorState

/**
 * Detects pivot highs and pivot lows on price and RSI.
 *
 * Pine Script equivalent:
 *   pLowPrice  = ta.pivotlow(low, pivLeft, pivRight)
 *   pHighPrice = ta.pivothigh(high, pivLeft, pivRight)
 *   pLowRSI    = ta.pivotlow(rsi, pivLeft, pivRight)
 *   pHighRSI   = ta.pivothigh(rsi, pivLeft, pivRight)
 *
 * A pivot low at index C is confirmed when:
 *   - low[C] <= low[C-1], low[C-2], ..., low[C-pivLeft]   (left side)
 *   - low[C] <= low[C+1], low[C+2], ..., low[C+pivRight]  (right side)
 *
 * The pivot is confirmed `pivRight` bars AFTER the actual pivot bar.
 * The buffer must hold at least (pivLeft + pivRight + 1) candles.
 */
class PivotDetector(private val config: DivergenceConfig) {

    private val bufferSize = config.pivotLeftBars + config.pivotRightBars + 1

    /**
     * Call this on every new candle. Detects pivots and updates
     * the prev/last pivot tracking in state.
     */
    fun detect(candle: CandleSnapshot, state: IndicatorState) {
        // Add candle to buffer
        state.pivotCandleBuffer.add(candle)
        if (state.pivotCandleBuffer.size > bufferSize) {
            state.pivotCandleBuffer.removeAt(0)
        }

        // Also maintain RSI buffer for RSI-based pivot detection
        if (!candle.rsi.isNaN()) {
            state.rsiBuffer.add(candle.rsi)
            if (state.rsiBuffer.size > bufferSize) {
                state.rsiBuffer.removeAt(0)
            }
        }

        // Need full buffer to detect pivots
        if (state.pivotCandleBuffer.size < bufferSize) return

        val centerIdx = config.pivotLeftBars  // index within the buffer
        val centerCandle = state.pivotCandleBuffer[centerIdx]

        // Check for pivot low (on price)
        val isPricePivotLow = isPivotLow(
            state.pivotCandleBuffer.map { it.low },
            centerIdx
        )

        // Check for pivot high (on price)
        val isPricePivotHigh = isPivotHigh(
            state.pivotCandleBuffer.map { it.high },
            centerIdx
        )

        // Check for RSI pivot low/high (only if RSI buffer is full)
        val isRsiPivotLow = if (state.rsiBuffer.size >= bufferSize) {
            isPivotLow(state.rsiBuffer.toList(), centerIdx)
        } else false

        val isRsiPivotHigh = if (state.rsiBuffer.size >= bufferSize) {
            isPivotHigh(state.rsiBuffer.toList(), centerIdx)
        } else false

        // Update pivot tracking (same logic as Pine Script)
        // Pine: if not na(pLowPrice) and not na(pLowRSI)
        if (isPricePivotLow && isRsiPivotLow) {
            state.prevLowPrice = state.lastLowPrice
            state.prevLowRsi = state.lastLowRsi
            state.prevLowIdx = state.lastLowIdx
            state.lastLowPrice = centerCandle.low
            state.lastLowRsi = state.rsiBuffer[centerIdx]
            state.lastLowIdx = centerCandle.barIndex
        }

        if (isPricePivotHigh && isRsiPivotHigh) {
            state.prevHighPrice = state.lastHighPrice
            state.prevHighRsi = state.lastHighRsi
            state.prevHighIdx = state.lastHighIdx
            state.lastHighPrice = centerCandle.high
            state.lastHighRsi = state.rsiBuffer[centerIdx]
            state.lastHighIdx = centerCandle.barIndex
        }
    }

    private fun isPivotLow(values: List<Double>, centerIdx: Int): Boolean {
        val center = values[centerIdx]
        for (i in 0 until config.pivotLeftBars) {
            if (center > values[i]) return false
        }
        for (i in centerIdx + 1 until values.size) {
            if (center > values[i]) return false
        }
        return true
    }

    private fun isPivotHigh(values: List<Double>, centerIdx: Int): Boolean {
        val center = values[centerIdx]
        for (i in 0 until config.pivotLeftBars) {
            if (center < values[i]) return false
        }
        for (i in centerIdx + 1 until values.size) {
            if (center < values[i]) return false
        }
        return true
    }
}
