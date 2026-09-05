package com.stitch80.processing.indicator

import com.stitch80.processing.state.IndicatorState
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.within
import org.junit.jupiter.api.Test

/**
 * ADX (Average Directional Index) via Wilder's smoothing — the highest-risk maths in this
 * change-set (docs/plans/2026-09-04-phase3-test-plan.md, section 3.2).
 *
 * Two confirmed defects motivate these tests:
 *
 *   - F1: True Range depends on the previous bar's close, but this calculator originally read
 *     `state.rsiPrevClose` — a field RsiCalculator overwrites with the CURRENT bar's close
 *     before ADX ever runs. Since low <= close <= high, both gap terms of the TR formula
 *     always collapsed, so TR silently degenerated to `high - low` on every bar and every
 *     price gap was invisible to the regime filter. The smoothed TR is the denominator of
 *     +DI/-DI, so understating it inflates DI, DX and ADX on every gapping bar. Fixed: reads
 *     `state.prevClose` instead, which IndicatorProcessor maintains correctly at end-of-bar.
 *
 *   - F2: the first bar set `adxWarmupCount = 1` before any DM/TR sample had been
 *     accumulated, so the accumulator held only `period - 1` samples when the warmup-boundary
 *     check fired. The first DX and first ADX therefore landed one bar early (bar 14 and
 *     bar 27 for period=14, instead of Wilder's bar 15 and bar 28). Fixed: the first bar sets
 *     `adxWarmupCount = 0`.
 *
 * `application.conf` turns `regime-filter.mode = "ADX"` on for exactly the gapping
 * instruments (GOLD, SILVER, CL, BRENTOIL, COPPER, NATGAS, EUR, GBP, JPY, DXY on 1d), so a
 * wrong ADX here silently mis-gates entries on precisely the symbols where it matters most.
 *
 * The 40-bar reference series below, and its expected +DI/-DI/ADX values, were computed by an
 * independent, from-scratch Python implementation of Wilder's ADX written directly from the
 * textbook definition for this task — not transcribed from this Kotlin file — so a shared
 * transcription error cannot hide in both the production code and its test.
 */
class AdxCalculatorTest {

    private data class Bar(val open: Double, val high: Double, val low: Double, val close: Double)

    /**
     * 40-bar OHLC series. Deterministic and hand-assembled (not random) so it stays readable
     * in a diff. Contains, by construction:
     *   - bar 12: a gap UP   (low  > previous bar's high)
     *   - bar 24: a gap DOWN (high < previous bar's low)
     *   - bar 32: an inside bar (high <= previous high and low >= previous low)
     * so the same series exercises both the F1 (True Range gap) fix and the F2 (ADX warmup
     * off-by-one) fix.
     */
    private val referenceBars = listOf(
        Bar(100.00, 101.20, 99.30, 100.80),   // 1
        Bar(100.80, 102.10, 100.20, 101.70),  // 2
        Bar(101.70, 103.00, 101.10, 102.60),  // 3
        Bar(102.60, 103.40, 101.90, 102.20),  // 4
        Bar(102.20, 102.90, 100.80, 101.10),  // 5
        Bar(101.10, 101.80, 100.10, 101.50),  // 6
        Bar(101.50, 103.20, 101.30, 102.90),  // 7
        Bar(102.90, 104.50, 102.60, 104.10),  // 8
        Bar(104.10, 105.30, 103.70, 105.00),  // 9
        Bar(105.00, 105.90, 104.20, 104.60),  // 10
        Bar(104.60, 105.10, 103.40, 103.80),  // 11
        Bar(105.90, 107.80, 105.90, 107.20),  // 12  gap UP: low(105.90) > prevHigh(105.10)
        Bar(107.20, 108.60, 106.80, 108.30),  // 13
        Bar(108.30, 109.90, 107.90, 109.50),  // 14
        Bar(109.50, 110.40, 108.60, 109.00),  // 15  <- first DX lands here (warmup boundary)
        Bar(109.00, 109.60, 107.30, 107.80),  // 16
        Bar(107.80, 108.40, 106.20, 106.70),  // 17
        Bar(106.70, 107.50, 105.80, 107.10),  // 18
        Bar(107.10, 108.90, 106.90, 108.50),  // 19
        Bar(108.50, 110.20, 108.10, 109.80),  // 20
        Bar(109.80, 111.60, 109.50, 111.20),  // 21
        Bar(111.20, 112.80, 110.90, 112.40),  // 22
        Bar(112.40, 113.50, 111.80, 112.00),  // 23  prevLow for bar 24's gap check = 111.80
        Bar(108.00, 108.90, 107.20, 107.90),  // 24  gap DOWN: high(108.90) < prevLow(111.80)
        Bar(107.90, 108.30, 106.10, 106.60),  // 25
        Bar(106.60, 107.20, 105.40, 106.90),  // 26
        Bar(106.90, 108.10, 106.50, 107.80),  // 27
        Bar(107.80, 109.30, 107.60, 108.90),  // 28  <- first ADX lands here (mean of DX 15..28)
        Bar(108.90, 110.10, 108.60, 109.70),  // 29
        Bar(109.70, 111.00, 109.40, 110.60),  // 30
        Bar(110.60, 112.20, 110.30, 111.80),  // 31
        Bar(111.80, 111.90, 110.60, 111.30),  // 32  inside bar: high<=prevHigh(112.20), low>=prevLow(110.30)
        Bar(111.30, 112.70, 110.90, 112.10),  // 33
        Bar(112.10, 113.80, 111.70, 113.40),  // 34
        Bar(113.40, 114.90, 112.90, 113.60),  // 35
        Bar(113.60, 114.20, 111.80, 112.30),  // 36
        Bar(112.30, 113.00, 110.60, 111.20),  // 37
        Bar(111.20, 112.40, 110.10, 112.00),  // 38
        Bar(112.00, 113.90, 111.60, 113.50),  // 39
        Bar(113.50, 115.20, 113.00, 114.80),  // 40
    )

    private data class Checkpoint(val bar: Int, val plusDi: Double, val minusDi: Double, val adx: Double)

    /** From wilder_adx_reference.py, full double precision (see class KDoc). */
    private val checkpoints = listOf(
        Checkpoint(bar = 28, plusDi = 34.29030426242154, minusDi = 24.409900259010634, adx = 35.00551406037708),
        Checkpoint(bar = 30, plusDi = 36.484518511385176, minusDi = 21.81016341785685, adx = 33.36247401618838),
        Checkpoint(bar = 35, plusDi = 39.41215480715762, minusDi = 15.46733808460259, adx = 34.242825640168554),
        Checkpoint(bar = 40, plusDi = 35.06027985652288, minusDi = 17.74738104170926, adx = 31.92512988194566),
    )

    /** Drives one bar through the calculator, then mirrors IndicatorProcessor's end-of-bar update. */
    private fun step(calculator: AdxCalculator, state: IndicatorState, bar: Bar) {
        calculator.calculate(bar.high, bar.low, state)
        state.prevClose = bar.close
    }

    @Test
    fun `reference series matches an independent Wilder ADX implementation at the warmup boundary and three later bars`() {
        val calculator = AdxCalculator(period = 14)
        val state = IndicatorState()
        val checkpointsByBar = checkpoints.associateBy { it.bar }

        referenceBars.forEachIndexed { index, bar ->
            step(calculator, state, bar)

            checkpointsByBar[index + 1]?.let { checkpoint ->
                val plusDi = 100.0 * state.adxPlusDmSmoothed / state.adxTrSmoothed
                val minusDi = 100.0 * state.adxMinusDmSmoothed / state.adxTrSmoothed
                assertThat(plusDi).isCloseTo(checkpoint.plusDi, within(1e-6))
                assertThat(minusDi).isCloseTo(checkpoint.minusDi, within(1e-6))
                assertThat(state.adxValue).isCloseTo(checkpoint.adx, within(1e-6))
            }
        }
    }

    @Test
    fun `the first bar returns without producing a DM or TR sample, since there is no previous bar`() {
        val calculator = AdxCalculator(period = 14)
        val state = IndicatorState()

        calculator.calculate(high = 101.20, low = 99.30, state = state)

        assertThat(state.adxWarmupCount).isEqualTo(0)
        assertThat(state.adxPlusDmSmoothed).isNaN()
        assertThat(state.adxMinusDmSmoothed).isNaN()
        assertThat(state.adxTrSmoothed).isNaN()
        assertThat(state.adxDxBuffer).isEmpty()
        assertThat(state.adxValue).isNaN()
        // Only the high/low bookkeeping needed for next bar's DM is updated.
        assertThat(state.adxPrevHigh).isEqualTo(101.20)
        assertThat(state.adxPrevLow).isEqualTo(99.30)
    }

    @Test
    fun `first DX appears at bar 15 and first ADX appears at bar 28, matching Wilder's reference for period 14`() {
        val calculator = AdxCalculator(period = 14)
        val state = IndicatorState()

        // Bars 1..14: warming up. No DX yet — the 14th DM/TR sample isn't accumulated until bar 15.
        referenceBars.take(14).forEach { bar ->
            step(calculator, state, bar)
            assertThat(state.adxDxBuffer).isEmpty()
            assertThat(state.adxValue).isNaN()
        }

        // Bar 15: the 14th sample lands, seeding the first DX.
        step(calculator, state, referenceBars[14])
        assertThat(state.adxDxBuffer).hasSize(1)
        assertThat(state.adxValue).isNaN() // ADX itself still needs 14 DX values, not just one

        // Bars 16..27: DX accumulates one at a time, ADX still not seeded.
        referenceBars.subList(15, 27).forEach { bar ->
            step(calculator, state, bar)
            assertThat(state.adxValue).isNaN()
        }
        assertThat(state.adxDxBuffer).hasSize(13)

        // Bar 28: the 14th DX value lands, seeding the first ADX as their mean.
        step(calculator, state, referenceBars[27])
        assertThat(state.adxDxBuffer).hasSize(14)
        assertThat(state.adxValue).isNotNaN()
    }

    @Test
    fun `plusDM and minusDM are both zero on an inside bar`() {
        // period = 1 makes the very first accumulated sample equal the raw (unsmoothed)
        // DM directly, since `smoothed = isNaN() ? sample : smoothed + sample` with nothing
        // accumulated yet is just `sample` — a direct window into the DM gate.
        val calculator = AdxCalculator(period = 1)
        val state = IndicatorState()

        calculator.calculate(high = 110.0, low = 90.0, state = state) // bar 1
        calculator.calculate(high = 105.0, low = 95.0, state = state) // bar 2: inside bar 1's range

        assertThat(state.adxPlusDmSmoothed).isEqualTo(0.0)
        assertThat(state.adxMinusDmSmoothed).isEqualTo(0.0)
    }

    @Test
    fun `plusDM equals the up move when it exceeds the down move and is positive`() {
        val calculator = AdxCalculator(period = 1)
        val state = IndicatorState()

        calculator.calculate(high = 100.0, low = 90.0, state = state) // bar 1
        calculator.calculate(high = 106.0, low = 92.0, state = state) // up=6, down=90-92=-2 -> gated to 0

        assertThat(state.adxPlusDmSmoothed).isEqualTo(6.0)
        assertThat(state.adxMinusDmSmoothed).isEqualTo(0.0)
    }

    @Test
    fun `minusDM equals the down move when it exceeds the up move and is positive`() {
        val calculator = AdxCalculator(period = 1)
        val state = IndicatorState()

        calculator.calculate(high = 100.0, low = 90.0, state = state) // bar 1
        calculator.calculate(high = 98.0, low = 83.0, state = state) // up=98-100=-2 -> gated to 0, down=90-83=7

        assertThat(state.adxPlusDmSmoothed).isEqualTo(0.0)
        assertThat(state.adxMinusDmSmoothed).isEqualTo(7.0)
    }

    @Test
    fun `equal-magnitude up and down moves cancel out — both DM are zero`() {
        // A classic "outside bar" that expands symmetrically. The gate requires the winning
        // move to be STRICTLY greater than the other, so a tie excludes both.
        val calculator = AdxCalculator(period = 1)
        val state = IndicatorState()

        calculator.calculate(high = 100.0, low = 90.0, state = state) // bar 1
        calculator.calculate(high = 105.0, low = 85.0, state = state) // up=5, down=5 -> neither strictly greater

        assertThat(state.adxPlusDmSmoothed).isEqualTo(0.0)
        assertThat(state.adxMinusDmSmoothed).isEqualTo(0.0)
    }

    @Test
    fun `Wilder recursion smooths TR, plusDM and minusDM as smoothed minus smoothed over period plus current`() {
        val period = 14
        val calculator = AdxCalculator(period)
        val state = IndicatorState()

        // Get past warmup (bars 1..20) so the recursive branch is active.
        referenceBars.take(20).forEach { bar -> step(calculator, state, bar) }
        val trBefore = state.adxTrSmoothed
        val plusDmBefore = state.adxPlusDmSmoothed
        val minusDmBefore = state.adxMinusDmSmoothed

        // Compute bar 21's own TR/+DM/-DM independently from the fixture, using the textbook
        // definitions, so this test doesn't depend on trusting a hardcoded magic number.
        val bar20 = referenceBars[19]
        val bar21 = referenceBars[20]
        val tr21 = maxOf(bar21.high - bar21.low, Math.abs(bar21.high - bar20.close), Math.abs(bar21.low - bar20.close))
        val up = bar21.high - bar20.high
        val down = bar20.low - bar21.low
        val plusDm21 = if (up > down && up > 0) up else 0.0
        val minusDm21 = if (down > up && down > 0) down else 0.0

        step(calculator, state, bar21)

        assertThat(state.adxTrSmoothed).isCloseTo(trBefore - trBefore / period + tr21, within(1e-9))
        assertThat(state.adxPlusDmSmoothed).isCloseTo(plusDmBefore - plusDmBefore / period + plusDm21, within(1e-9))
        assertThat(state.adxMinusDmSmoothed).isCloseTo(minusDmBefore - minusDmBefore / period + minusDm21, within(1e-9))
    }

    @Test
    fun `ADX seeds as the mean of the first period DX values, then recurses as adx times period-1 plus dx over period`() {
        val period = 14
        val calculator = AdxCalculator(period)
        val state = IndicatorState()

        referenceBars.take(28).forEach { bar -> step(calculator, state, bar) }
        assertThat(state.adxDxBuffer).hasSize(period)
        assertThat(state.adxValue).isCloseTo(state.adxDxBuffer.average(), within(1e-9))

        val adxAtBar28 = state.adxValue
        step(calculator, state, referenceBars[28])

        val dx29 = state.adxDxBuffer.last()
        val expectedAdx29 = (adxAtBar28 * (period - 1) + dx29) / period
        assertThat(state.adxValue).isCloseTo(expectedAdx29, within(1e-9))
    }

    @Test
    fun `DX is zero and never divides by zero when smoothed TR is zero (flat series)`() {
        val calculator = AdxCalculator(period = 3)
        val state = IndicatorState()

        repeat(10) {
            calculator.calculate(high = 50.0, low = 50.0, state = state)
            state.prevClose = 50.0
        }

        assertThat(state.adxTrSmoothed).isEqualTo(0.0)
        assertThat(state.adxDxBuffer).allSatisfy { assertThat(it).isEqualTo(0.0) }
        assertThat(state.adxValue).isEqualTo(0.0)
    }

    @Test
    fun `DX is zero when plusDI and minusDI are both zero despite nonzero TR (contracting inside bars)`() {
        // Each bar sits strictly inside the previous bar's high-low range, so DM is zero
        // every time, yet high > low keeps TR positive. This is the "+DI + -DI == 0" branch
        // of computeDx, distinct from (and unreachable via) the "smoothed TR == 0" branch
        // above — a truly flat series returns before ever computing +DI/-DI at all.
        val calculator = AdxCalculator(period = 3)
        val state = IndicatorState()

        val highs = listOf(110.0, 108.0, 106.0, 104.0, 102.0)
        val lows = listOf(90.0, 92.0, 94.0, 96.0, 98.0)
        highs.zip(lows).forEach { (h, l) -> calculator.calculate(high = h, low = l, state = state) }

        assertThat(state.adxTrSmoothed).isGreaterThan(0.0)
        assertThat(state.adxPlusDmSmoothed).isEqualTo(0.0)
        assertThat(state.adxMinusDmSmoothed).isEqualTo(0.0)
        assertThat(state.adxDxBuffer).allSatisfy { assertThat(it).isEqualTo(0.0) }
    }

    @Test
    fun `adxDxBuffer never grows past period entries`() {
        val period = 14
        val calculator = AdxCalculator(period)
        val state = IndicatorState()

        referenceBars.forEach { bar ->
            step(calculator, state, bar)
            assertThat(state.adxDxBuffer.size).isLessThanOrEqualTo(period)
        }
        assertThat(state.adxDxBuffer).hasSize(period) // stabilizes at exactly `period` once past warmup
    }

    @Test
    fun `F1 regression guard - a gap bar produces a True Range strictly greater than high minus low`() {
        // period = 1 again, so adxTrSmoothed after the second bar equals that bar's own raw
        // TR directly (no averaging yet), giving a clean window onto the TR computation.
        val calculator = AdxCalculator(period = 1)
        val state = IndicatorState()

        calculator.calculate(high = 100.0, low = 95.0, state = state) // bar 1
        state.prevClose = 99.0 // bar 1's close, maintained by IndicatorProcessor at end-of-bar

        // Bar 2 gaps up: its entire range sits above bar 1's close.
        calculator.calculate(high = 110.0, low = 106.0, state = state)

        val intrabarRange = 110.0 - 106.0
        assertThat(state.adxTrSmoothed).isGreaterThan(intrabarRange)
        assertThat(state.adxTrSmoothed).isCloseTo(110.0 - 99.0, within(1e-9)) // |high - prevClose| dominates
    }
}
