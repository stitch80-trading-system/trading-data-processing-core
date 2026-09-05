package com.stitch80.processing.indicator

import com.stitch80.processing.config.EmaWaveRibbonConfig
import com.stitch80.processing.state.IndicatorState
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.within
import org.junit.jupiter.api.Test

/**
 * EmaWaveCalculator seeds five independent EMAs (ribbon High/Close/Low at ribbonPeriod, plus
 * signal Fast/Slow on Close) with an SMA and then recurses. Every EMA Wave signal, stop-loss
 * and trailing-stop calculation downstream reads these five values directly, so a wrong seed,
 * an off-by-one warmup boundary, or a price input crossed between the three ribbon EMAs would
 * silently shift every threshold the strategy trades on instead of throwing.
 *
 * State is also restored from the Kafka Streams state store across restarts, and Phase 4 makes
 * the periods themselves registry-driven per symbol. These tests pin the current warmup and
 * seeding behaviour — including the F8 defect where a restored warmupCount already past the
 * period, paired with a still-NaN EMA, can never recover — so a maths change here gets caught
 * instead of shipped silently.
 */
class EmaWaveCalculatorTest {

    @Test
    fun `each EMA stays NaN until its own period, then turns live independently of the others`() {
        val config = EmaWaveRibbonConfig(ribbonPeriod = 34, signalFastPeriod = 8, signalSlowPeriod = 21)
        val calculator = EmaWaveCalculator(config)
        val state = IndicatorState()

        repeat(8) { calculator.calculate(high = 50.0, close = 50.0, low = 50.0, state = state) }
        assertThat(state.emaWave8).isNotNaN()
        assertThat(state.emaWave21).isNaN()
        assertThat(state.emaWave34High).isNaN()
        assertThat(state.emaWave34Close).isNaN()
        assertThat(state.emaWave34Low).isNaN()

        repeat(13) { calculator.calculate(high = 50.0, close = 50.0, low = 50.0, state = state) } // bars 9..21
        assertThat(state.emaWave21).isNotNaN()
        assertThat(state.emaWave34High).isNaN()
        assertThat(state.emaWave34Close).isNaN()
        assertThat(state.emaWave34Low).isNaN()

        repeat(13) { calculator.calculate(high = 50.0, close = 50.0, low = 50.0, state = state) } // bars 22..34
        assertThat(state.emaWave8).isNotNaN()
        assertThat(state.emaWave21).isNotNaN()
        assertThat(state.emaWave34High).isNotNaN()
        assertThat(state.emaWave34Close).isNotNaN()
        assertThat(state.emaWave34Low).isNotNaN()
    }

    @Test
    fun `the SMA seed equals the arithmetic mean of the first period closes`() {
        val config = EmaWaveRibbonConfig(ribbonPeriod = 34, signalFastPeriod = 8, signalSlowPeriod = 21)
        val calculator = EmaWaveCalculator(config)
        val state = IndicatorState()

        val closes = listOf(1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0)
        closes.forEach { close -> calculator.calculate(high = close, close = close, low = close, state = state) }

        val expectedSeed = closes.sum() / closes.size
        assertThat(state.emaWave8).isCloseTo(expectedSeed, within(1e-12))
    }

    @Test
    fun `the first recursive value after the seed follows value times k plus seed times one minus k`() {
        val period = 8
        val config = EmaWaveRibbonConfig(ribbonPeriod = 34, signalFastPeriod = period, signalSlowPeriod = 21)
        val calculator = EmaWaveCalculator(config)
        val state = IndicatorState()

        val warmupCloses = listOf(1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0)
        warmupCloses.forEach { close -> calculator.calculate(high = close, close = close, low = close, state = state) }
        val seed = warmupCloses.sum() / warmupCloses.size

        val nextClose = 20.0
        calculator.calculate(high = nextClose, close = nextClose, low = nextClose, state = state)

        val k = 2.0 / (period + 1)
        val expected = nextClose * k + seed * (1 - k)
        assertThat(state.emaWave8).isCloseTo(expected, within(1e-12))
    }

    @Test
    fun `the three ribbon EMAs consume high, close and low independently without cross-contamination`() {
        val config = EmaWaveRibbonConfig(ribbonPeriod = 5, signalFastPeriod = 8, signalSlowPeriod = 21)
        val calculator = EmaWaveCalculator(config)
        val state = IndicatorState()

        val closes = listOf(100.0, 101.0, 102.0, 103.0, 104.0)
        closes.forEach { close ->
            calculator.calculate(high = close + 5.0, close = close, low = close - 5.0, state = state)
        }

        // mean(close) = 102, mean(high) = mean(close)+5 = 107, mean(low) = mean(close)-5 = 97
        assertThat(state.emaWave34High).isCloseTo(107.0, within(1e-12))
        assertThat(state.emaWave34Close).isCloseTo(102.0, within(1e-12))
        assertThat(state.emaWave34Low).isCloseTo(97.0, within(1e-12))
        assertThat(state.emaWave34High - state.emaWave34Low).isCloseTo(10.0, within(1e-12))
    }

    // KNOWN: F8 in docs/plans/2026-09-04-phase3-test-plan.md — reachable in Phase 4 when periods become registry-driven.
    @Test
    fun `KNOWN issue F8 - a restored warmupCount past the period with a NaN EMA never recovers`() {
        val config = EmaWaveRibbonConfig(ribbonPeriod = 34, signalFastPeriod = 8, signalSlowPeriod = 21)
        val calculator = EmaWaveCalculator(config)
        // Simulates state restored from RocksDB after a period change: warmupCount is already
        // past the fast period, but emaWave8 was never seeded under the new period (stays NaN).
        val state = IndicatorState(emaWaveWarmupCount = 10)

        calculator.calculate(high = 50.0, close = 50.0, low = 50.0, state = state)
        assertThat(state.emaWave8).isNaN()

        repeat(4) { calculator.calculate(high = 50.0, close = 50.0, low = 50.0, state = state) }
        assertThat(state.emaWave8).isNaN()
    }
}
