package com.stitch80.processing.indicator

import com.stitch80.processing.config.AtrConfig
import com.stitch80.processing.state.IndicatorState
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.within
import org.junit.jupiter.api.Test

/**
 * ATR (Average True Range) calculator using SMA-based smoothing.
 *
 * True Range depends on the previous bar's CLOSE, not just this bar's own high/low — the F1
 * defect (docs/plans/2026-09-04-phase3-test-plan.md) had this calculator reading
 * `state.rsiPrevClose`, a field RsiCalculator overwrites with the CURRENT bar's close before
 * ATR ever runs. Since low <= close <= high, both gap terms of the TR formula always
 * collapsed, so True Range silently degenerated to `high - low` on every bar and every price
 * gap was hidden. ATR feeds Divergence+Momentum SL/TP, the EMA Wave ATR_OFFSET initial stop,
 * the RIBBON_TRAIL/CHANDELIER trailing stops, and the ATR regime filter, so an understated TR
 * understates every stop distance computed from it — worst on gapping instruments. These tests
 * pin the fixed behaviour — reading `state.prevClose`, which IndicatorProcessor maintains
 * correctly at end-of-bar — and guard against the regression recurring.
 */
class AtrCalculatorTest {

    @Test
    fun `F1 regression guard - True Range on a gap-up bar is high minus prevClose when that exceeds the intrabar range`() {
        val calculator = AtrCalculator(AtrConfig(length = 3))
        val state = IndicatorState(prevClose = 99.0) // previous bar closed at 99

        // Gaps up: this bar's entire range sits above the previous close.
        calculator.calculate(high = 110.0, low = 106.0, state = state)

        val intrabarRange = 110.0 - 106.0
        assertThat(state.atrTrBuffer.single()).isGreaterThan(intrabarRange)
        assertThat(state.atrTrBuffer.single()).isCloseTo(110.0 - 99.0, within(1e-9)) // |high - prevClose| dominates
    }

    @Test
    fun `the first bar falls back to high minus low because state prevClose is NaN`() {
        val calculator = AtrCalculator(AtrConfig(length = 3))
        val state = IndicatorState() // prevClose defaults to NaN

        calculator.calculate(high = 101.20, low = 99.30, state = state)

        assertThat(state.atrTrBuffer.single()).isCloseTo(101.20 - 99.30, within(1e-9))
    }

    @Test
    fun `ATR stays NaN until length True Range samples have accumulated`() {
        val calculator = AtrCalculator(AtrConfig(length = 5))
        val state = IndicatorState()

        repeat(4) { i ->
            calculator.calculate(high = 100.0 + i, low = 98.0 + i, state = state)
            assertThat(state.atrValue).isNaN()
        }

        calculator.calculate(high = 104.0, low = 102.0, state = state)
        assertThat(state.atrValue).isNotNaN()
    }

    @Test
    fun `ATR is the simple average of the last length True Range values, and the buffer never grows past length`() {
        val length = 4
        val calculator = AtrCalculator(AtrConfig(length))
        val state = IndicatorState()

        val highs = listOf(101.0, 103.0, 102.0, 105.0, 108.0, 107.0, 110.0)
        val lows = listOf(99.0, 100.0, 100.0, 101.0, 104.0, 103.0, 106.0)
        highs.zip(lows).forEach { (h, l) ->
            calculator.calculate(high = h, low = l, state = state)
            assertThat(state.atrTrBuffer.size).isLessThanOrEqualTo(length)
        }

        assertThat(state.atrTrBuffer).hasSize(length)
        // state.prevClose is never set in this test, so every TR here is the plain high - low
        // fallback — the buffer holds the last `length` such ranges and ATR is their average.
        val expectedTr = highs.zip(lows).map { (h, l) -> h - l }.takeLast(length)
        assertThat(state.atrValue).isCloseTo(expectedTr.average(), within(1e-9))
    }
}
