package com.stitch80.processing.indicator

import com.stitch80.processing.state.IndicatorState
import kotlin.math.abs
import kotlin.math.max

/**
 * ADX (Average Directional Index) calculator using Wilder's smoothing.
 *
 * Computation chain:
 *   TR, +DM, -DM  (per bar)
 *   → Wilder-smoothed TR, +DM, -DM  (over [period])
 *   → +DI, -DI
 *   → DX
 *   → ADX = Wilder-smoothed DX (over [period])
 *
 * Requires approximately 2 × period bars before producing the first ADX value.
 *
 * Only instantiated when regime-filter.mode = "ADX".
 */
class AdxCalculator(private val period: Int) {

    fun calculate(high: Double, low: Double, state: IndicatorState) {
        val prevHigh = state.adxPrevHigh
        val prevLow = state.adxPrevLow

        // Store current for next bar
        state.adxPrevHigh = high
        state.adxPrevLow = low

        // Need previous bar's high/low to compute DM. No DM/TR sample exists yet, so the
        // warmup counter starts at 0 (not 1) — it only counts bars where a sample was
        // actually accumulated (see the `else` branch below). Starting it at 1 here would
        // make the counter one ahead of the true sample count, pulling the first DX (and
        // therefore the first ADX) forward by one bar.
        if (prevHigh.isNaN()) {
            state.adxWarmupCount = 0
            return
        }

        state.adxWarmupCount++

        // True Range (uses state.prevClose, maintained by IndicatorProcessor at end-of-bar;
        // NaN on the first bar for this symbol-interval, which falls back to high - low below)
        val prevClose = state.prevClose
        val tr = if (prevClose.isNaN()) {
            high - low
        } else {
            max(high - low, max(abs(high - prevClose), abs(low - prevClose)))
        }

        // Directional Movement
        val upMove = high - prevHigh
        val downMove = prevLow - low
        val plusDm = if (upMove > downMove && upMove > 0) upMove else 0.0
        val minusDm = if (downMove > upMove && downMove > 0) downMove else 0.0

        if (state.adxWarmupCount <= period) {
            // Accumulating initial sums
            state.adxPlusDmSmoothed = if (state.adxPlusDmSmoothed.isNaN()) plusDm
            else state.adxPlusDmSmoothed + plusDm
            state.adxMinusDmSmoothed = if (state.adxMinusDmSmoothed.isNaN()) minusDm
            else state.adxMinusDmSmoothed + minusDm
            state.adxTrSmoothed = if (state.adxTrSmoothed.isNaN()) tr
            else state.adxTrSmoothed + tr

            if (state.adxWarmupCount == period) {
                // First DX at warmup boundary
                val dx = computeDx(state.adxPlusDmSmoothed, state.adxMinusDmSmoothed, state.adxTrSmoothed)
                state.adxDxBuffer.add(dx)
            }
        } else {
            // Wilder's smoothing for +DM, -DM, TR
            state.adxPlusDmSmoothed = state.adxPlusDmSmoothed -
                    state.adxPlusDmSmoothed / period + plusDm
            state.adxMinusDmSmoothed = state.adxMinusDmSmoothed -
                    state.adxMinusDmSmoothed / period + minusDm
            state.adxTrSmoothed = state.adxTrSmoothed -
                    state.adxTrSmoothed / period + tr

            // Compute DX
            val dx = computeDx(state.adxPlusDmSmoothed, state.adxMinusDmSmoothed, state.adxTrSmoothed)

            state.adxDxBuffer.add(dx)
            if (state.adxDxBuffer.size > period) {
                state.adxDxBuffer.removeAt(0)
            }

            // ADX = SMA of first N DX values, then Wilder's smoothing
            if (state.adxDxBuffer.size == period && state.adxValue.isNaN()) {
                state.adxValue = state.adxDxBuffer.average()
            } else if (!state.adxValue.isNaN()) {
                state.adxValue = (state.adxValue * (period - 1) + dx) / period
            }
        }
    }

    /** Computes DX from smoothed +DM, -DM, TR values. */
    private fun computeDx(smoothedPlusDm: Double, smoothedMinusDm: Double, smoothedTr: Double): Double {
        if (smoothedTr == 0.0) return 0.0
        val plusDi = 100.0 * smoothedPlusDm / smoothedTr
        val minusDi = 100.0 * smoothedMinusDm / smoothedTr
        val diSum = plusDi + minusDi
        return if (diSum != 0.0) 100.0 * abs(plusDi - minusDi) / diSum else 0.0
    }
}
