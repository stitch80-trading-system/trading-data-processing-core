package com.stitch80.processing.signal

import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test

/**
 * `EmaWaveSignalDetector.detect()` is the pipeline that decides whether a BUY/SELL signal fires
 * on a bar, and every call mutates `IndicatorState` as a side effect — trend counters, crossover
 * tracking and the inside-bar flag all persist into the next bar's decision. A wrong early
 * return, an off-by-one in a threshold, or a stale flag silently changes which bars trade
 * without ever throwing.
 *
 * These tests drive the detector directly against a hand-built `IndicatorState` (bypassing the
 * Kafka Streams topology, per the Phase 3 test plan) so each pipeline step is isolated: the
 * warmup guard, the trend confirmation threshold, the crossover-hold off-by-one, and the F3
 * state-update-on-signal-path defect fixed alongside this test file. The F3 regression case and
 * the F4 characterisation exist specifically so Phase 4's config rewrite cannot change this
 * behaviour silently — see docs/plans/2026-09-04-phase3-test-plan.md.
 */
class EmaWaveSignalDetectorPipelineTest {

    @Test
    fun `warmup guard - any one of the five ribbon EMAs still NaN produces an empty result and mutates no state`() {
        val config = EmaWaveFixtures.config()
        val detector = EmaWaveSignalDetector(config)

        // Every other BUY condition is satisfied — BULLISH trend, a held BULLISH crossover, and
        // a pullback close (99.0) that would trigger EMA21_CONFLUENCE — so if the warmup guard at
        // EmaWaveSignalDetector.kt:37-41 were deleted, this bar would fire a BUY unless the
        // specific NaN'd EMA in each state still blocks it. That proves the guard is load-bearing
        // rather than merely restating a result these fixtures could never have produced anyway.
        val statesWithOneNanEma = listOf(
            EmaWaveFixtures.warmedState(
                ema34High = Double.NaN, trend = "BULLISH", crossoverDirection = "BULLISH",
                barsSinceCrossover = 3, barsAboveRibbon = 3,
            ),
            EmaWaveFixtures.warmedState(
                ema34Close = Double.NaN, trend = "BULLISH", crossoverDirection = "BULLISH",
                barsSinceCrossover = 3, barsAboveRibbon = 3,
            ),
            EmaWaveFixtures.warmedState(
                ema34Low = Double.NaN, trend = "BULLISH", crossoverDirection = "BULLISH",
                barsSinceCrossover = 3, barsAboveRibbon = 3,
            ),
            EmaWaveFixtures.warmedState(
                ema8 = Double.NaN, trend = "BULLISH", crossoverDirection = "BULLISH",
                barsSinceCrossover = 3, barsAboveRibbon = 3,
            ),
            EmaWaveFixtures.warmedState(
                ema21 = Double.NaN, trend = "BULLISH", crossoverDirection = "BULLISH",
                barsSinceCrossover = 3, barsAboveRibbon = 3,
            ),
        )

        statesWithOneNanEma.forEach { state ->
            val result = detector.detect(state, open = 99.0, close = 99.0, high = 99.5, low = 98.5, volume = 1.0)

            assertThat(result.signal).isNull()
            assertThat(result.signalType).isNull()
            assertThat(state.emaWaveBarsAboveRibbon).isEqualTo(3)
            assertThat(state.emaWaveBarsSinceCrossover).isEqualTo(3)
        }
    }

    @Test
    fun `enabled = false produces an empty result and mutates no state`() {
        val config = EmaWaveFixtures.config(enabled = false)
        val detector = EmaWaveSignalDetector(config)
        // Would fire a BUY (EMA21_CONFLUENCE) if the `enabled` guard at
        // EmaWaveSignalDetector.kt:34 were removed — BULLISH trend, a held BULLISH crossover and
        // a close (99.0) at/below EMA(21)'s default of 100.0 satisfy every other BUY condition.
        val state = EmaWaveFixtures.warmedState(
            trend = "BULLISH",
            crossoverDirection = "BULLISH",
            barsSinceCrossover = 3,
            barsAboveRibbon = 4,
        )

        val result = detector.detect(state, open = 99.0, close = 99.0, high = 99.5, low = 98.5, volume = 1.0)

        assertThat(result.signal).isNull()
        assertThat(result.signalType).isNull()
        assertThat(state.emaWaveBarsAboveRibbon).isEqualTo(4)
        assertThat(state.emaWaveBarsSinceCrossover).isEqualTo(3)
    }

    @Test
    fun `trend confirmation requires minBarsAboveBelow consecutive closes beyond the ribbon before it flips`() {
        val config = EmaWaveFixtures.config(minBarsAboveBelow = 5)
        val detector = EmaWaveSignalDetector(config)
        val state = EmaWaveFixtures.warmedState()

        // Close (120.0) is above EMA(34 High) = 110.0 on every bar.
        repeat(4) { i ->
            detector.detect(state, open = 120.0, close = 120.0, high = 121.0, low = 119.0, volume = 1.0)
            assertThat(state.emaWaveBarsAboveRibbon).isEqualTo(i + 1)
            assertThat(state.emaWaveTrend).isEqualTo("NONE")
        }

        detector.detect(state, open = 120.0, close = 120.0, high = 121.0, low = 119.0, volume = 1.0)
        assertThat(state.emaWaveBarsAboveRibbon).isEqualTo(5)
        assertThat(state.emaWaveTrend).isEqualTo("BULLISH")
    }

    @Test
    fun `a close inside the ribbon neither increments nor resets the above-below counters`() {
        val config = EmaWaveFixtures.config()
        val detector = EmaWaveSignalDetector(config)
        val state = EmaWaveFixtures.warmedState(barsAboveRibbon = 3, barsBelowRibbon = 0)

        // Close (100.0) sits inside [EMA(34 Low)=90.0, EMA(34 High)=110.0].
        detector.detect(state, open = 100.0, close = 100.0, high = 101.0, low = 99.0, volume = 1.0)

        assertThat(state.emaWaveBarsAboveRibbon).isEqualTo(3)
        assertThat(state.emaWaveBarsBelowRibbon).isEqualTo(0)
    }

    @Test
    fun `trend is preserved during a pullback that dips below the ribbon without reaching the opposite threshold`() {
        val config = EmaWaveFixtures.config(minBarsAboveBelow = 5)
        val detector = EmaWaveSignalDetector(config)
        val state = EmaWaveFixtures.warmedState(trend = "BULLISH", barsAboveRibbon = 0, barsBelowRibbon = 0)

        // Close (85.0) dips below EMA(34 Low) = 90.0 for two bars — nowhere near the 5-bar
        // threshold needed to flip the trend to BEARISH.
        repeat(2) {
            detector.detect(state, open = 85.0, close = 85.0, high = 86.0, low = 84.0, volume = 1.0)
        }

        assertThat(state.emaWaveBarsBelowRibbon).isEqualTo(2)
        // The `else` branch at line 92 preserves the existing trend — it does not reset to NONE.
        assertThat(state.emaWaveTrend).isEqualTo("BULLISH")
    }

    @Test
    fun `crossover off-by-one - barsSinceCrossover is already 1 on the crossover bar, so a 3-bar hold first permits a signal two bars later`() {
        val config = EmaWaveFixtures.config(crossoverHoldBars = 3)
        val detector = EmaWaveSignalDetector(config)
        val state = EmaWaveFixtures.warmedState(
            trend = "BULLISH",
            prevEma8 = 95.0,
            prevEma21 = 100.0,
            ema8 = 105.0,
            ema21 = 100.0,
        )

        // Bar 0 — the crossover bar itself (8 crosses above 21).
        var result = detector.detect(state, open = 100.0, close = 100.0, high = 101.0, low = 99.0, volume = 1.0)
        assertThat(state.emaWaveCrossoverDirection).isEqualTo("BULLISH")
        assertThat(state.emaWaveBarsSinceCrossover).isEqualTo(1) // set to 0, then incremented in the same call
        assertThat(result.signal).isNull()

        // Bar 1 — one bar after the crossover, still short of the 3-bar hold.
        state.barIndex++
        state.emaWavePrevEma8 = 105.0
        state.emaWavePrevEma21 = 100.0
        state.emaWave8 = 106.0
        state.emaWave21 = 100.0
        result = detector.detect(state, open = 100.0, close = 100.0, high = 101.0, low = 99.0, volume = 1.0)
        assertThat(state.emaWaveBarsSinceCrossover).isEqualTo(2)
        assertThat(result.signal).isNull()

        // Bar 2 — two bars after the crossover: the hold requirement is now met and every other
        // BUY condition (trend, ribbon-zone pullback, entry trigger, regime, cooldown) is
        // already satisfied, so the signal fires on exactly this bar, not before.
        state.barIndex++
        state.emaWavePrevEma8 = 106.0
        state.emaWavePrevEma21 = 100.0
        state.emaWave8 = 107.0
        state.emaWave21 = 100.0
        result = detector.detect(state, open = 100.0, close = 100.0, high = 101.0, low = 99.0, volume = 1.0)
        assertThat(state.emaWaveBarsSinceCrossover).isEqualTo(3)
        assertThat(result.signal).isEqualTo("BUY")
        assertThat(result.signalType).isEqualTo("RIBBON_MIDPOINT")
    }

    @Test
    fun `a broken crossover resets direction to NONE and the bar counter to 0`() {
        val config = EmaWaveFixtures.config()
        val detector = EmaWaveSignalDetector(config)
        // A stale BULLISH direction (as if recorded several bars ago) whose EMA(8)/EMA(21)
        // relationship no longer matches it on either the previous or the current bar.
        val state = EmaWaveFixtures.warmedState(
            crossoverDirection = "BULLISH",
            barsSinceCrossover = 5,
            prevEma8 = 95.0,
            prevEma21 = 100.0,
            ema8 = 96.0,
            ema21 = 100.0,
        )

        detector.detect(state, open = 100.0, close = 100.0, high = 101.0, low = 99.0, volume = 1.0)

        assertThat(state.emaWaveCrossoverDirection).isEqualTo("NONE")
        assertThat(state.emaWaveBarsSinceCrossover).isEqualTo(0)
    }

    @Test
    fun `F3 regression - a bar that fires a BUY still updates emaWavePrevInsideBar`() {
        val config = EmaWaveFixtures.config(crossoverHoldBars = 3)
        val detector = EmaWaveSignalDetector(config)
        val state = EmaWaveFixtures.warmedState(
            trend = "BULLISH",
            crossoverDirection = "BULLISH",
            barsSinceCrossover = 3,
            prevHigh = 105.0,
            prevLow = 95.0,
        )

        // high (101.0) < prevHigh (105.0) and low (99.0) > prevLow (95.0): this bar is itself an
        // inside bar relative to the previous one, so emaWavePrevInsideBar should flip to true
        // for the next bar's INSIDE_BAR_BREAKOUT trigger to read correctly.
        val result = detector.detect(state, open = 100.0, close = 100.0, high = 101.0, low = 99.0, volume = 1.0)

        assertThat(result.signal).isEqualTo("BUY")
        // Before the F3 fix this stayed false: the BUY branch returned at the old line 63,
        // before the inside-bar update ever ran.
        assertThat(state.emaWavePrevInsideBar).isTrue()
    }

    // KNOWN: F4 in docs/plans/2026-09-04-phase3-test-plan.md
    @Test
    fun `KNOWN issue F4 - the post-signal reset of emaWaveBarsAboveRibbon does not re-arm the trend requirement`() {
        val config = EmaWaveFixtures.config()
        val detector = EmaWaveSignalDetector(config)
        val state = EmaWaveFixtures.warmedState(
            trend = "BULLISH",
            crossoverDirection = "BULLISH",
            barsSinceCrossover = 3,
            barsAboveRibbon = 5,
        )

        // Fire a REAL BUY (EMA21_CONFLUENCE: close 99.0 <= EMA(21) default of 100.0).
        // evaluateBuySignal resets emaWaveBarsAboveRibbon to 0 as a side effect, apparently to
        // force a fresh trend confirmation.
        val buyResult = detector.detect(state, open = 99.0, close = 99.0, high = 99.5, low = 98.5, volume = 1.0)
        assertThat(buyResult.signal).isEqualTo("BUY")
        assertThat(state.emaWaveBarsAboveRibbon).isEqualTo(0)

        // One more bar: a neutral close back inside the ribbon — nowhere near the 5 consecutive
        // above-ribbon closes minBarsAboveBelow would normally require to (re-)confirm BULLISH.
        detector.detect(state, open = 100.0, close = 100.0, high = 101.0, low = 99.0, volume = 1.0)

        // KNOWN: the reset above never re-arms anything. updateTrendTracking's `else` branch
        // preserves whatever trend was already set whenever neither counter reaches the
        // threshold, so BULLISH survives the reset intact — only cooldown actually gates
        // re-entry. This is current behaviour, pinned as-is, not a fix.
        assertThat(state.emaWaveTrend).isEqualTo("BULLISH")
        assertThat(state.emaWaveBarsAboveRibbon).isEqualTo(0)
    }
}
