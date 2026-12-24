package com.stitch80.processing.topology

import com.stitch80.processing.config.AppConfig
import com.stitch80.processing.config.EmaWaveRibbonConfig
import com.stitch80.processing.state.IndicatorState
import org.apache.avro.generic.GenericRecord
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.within
import org.junit.jupiter.api.Test

/** A state store written under one set of EMA periods, read by a topology configured with another. */
class EmaPeriodChangeTest {

    private val periods = EmaWaveRibbonConfig(ribbonPeriod = 34, signalFastPeriod = 8, signalSlowPeriod = 21)

    @Test
    fun `an unseeded EMA whose period shrinks below the bars already seen is seeded again`() {
        val state = stateAfter(25, periods)

        val rows = resume(state, periods.copy(ribbonPeriod = 20), from = 25, bars = 20)

        assertThat(rows.take(19).map { it.get("ema34High") }).containsOnlyNulls()
        // Simple average of the highs of bars 25..44
        assertThat(rows.last().get("ema34High") as Double).isCloseTo(135.5, within(1e-9))
    }

    @Test
    fun `a seeded ribbon whose period changes warms up again and the signal EMAs carry on`() {
        val state = stateAfter(40, periods)
        val unchanged = resume(state, periods, from = 40, bars = 20)

        val changed = resume(stateAfter(40, periods), periods.copy(ribbonPeriod = 20), from = 40, bars = 20)

        assertThat(changed.take(19).map { it.get("ema34Low") }).containsOnlyNulls()
        assertThat(changed.last().get("ema34Low") as Double).isCloseTo(148.5, within(1e-9))
        assertThat(changed.map { it.get("ema8") }).isEqualTo(unchanged.map { it.get("ema8") })
        assertThat(changed.map { it.get("ema21") }).isEqualTo(unchanged.map { it.get("ema21") })
        assertThat(changed.map { it.get("atr") }).isEqualTo(unchanged.map { it.get("atr") })
    }

    @Test
    fun `a changed signal EMA period warms up again and the ribbon carries on`() {
        val unchanged = resume(stateAfter(40, periods), periods, from = 40, bars = 30)

        val changed = resume(stateAfter(40, periods), periods.copy(signalSlowPeriod = 30), from = 40, bars = 30)

        assertThat(changed.take(29).map { it.get("ema21") }).containsOnlyNulls()
        // Simple average of the closes of bars 40..69
        assertThat(changed.last().get("ema21") as Double).isCloseTo(154.5, within(1e-9))
        assertThat(changed.map { it.get("ema8") }).isEqualTo(unchanged.map { it.get("ema8") })
        assertThat(changed.map { it.get("ema34High") }).isEqualTo(unchanged.map { it.get("ema34High") })
    }

    @Test
    fun `state that depends on a re-seeded EMA is cleared and the rest is kept`() {
        val state = stateAfter(40, periods).apply {
            emaWaveTrend = "BULLISH"
            emaWaveBarsAboveRibbon = 7
            emaWaveCrossoverDirection = "BULLISH"
            emaWaveBarsSinceCrossover = 4
            emaWaveLastSignalBar = 30
        }

        TopologyHarness(config(periods.copy(ribbonPeriod = 20))).use { harness ->
            harness.store.put(TopologyHarness.STATE_KEY, state)
            harness.pipeBar(40)

            val after = harness.store.get(TopologyHarness.STATE_KEY)
            assertThat(after.emaWaveTrend).isEqualTo("NONE")
            assertThat(after.emaWaveBarsAboveRibbon).isEqualTo(0)
            assertThat(after.emaWaveRibbon34HighHistory).isEmpty()
            assertThat(after.emaWaveCrossoverDirection).isEqualTo("NONE")
            assertThat(after.emaWaveBarsSinceCrossover).isEqualTo(0)
            assertThat(after.emaWaveLastSignalBar).isEqualTo(30)
            assertThat(after.barIndex).isEqualTo(41)
        }
    }

    @Test
    fun `state saved without periods and stuck with an empty EMA is seeded again`() {
        val state = IndicatorState(barIndex = 100, emaWaveWarmupCount = 100)

        val rows = resume(state, periods, from = 100, bars = 34)

        assertThat(rows.last().get("ema34High")).isNotNull()
        assertThat(rows.last().get("ema8")).isNotNull()
        assertThat(rows.last().get("ema21")).isNotNull()
    }

    private fun config(ribbon: EmaWaveRibbonConfig): AppConfig {
        val base = AppConfig.load()
        return base.copy(emaWave = base.emaWave.copy(ribbon = ribbon))
    }

    private fun TopologyHarness.pipeBar(bar: Int) = pipe(bar, high = 101.0 + bar, low = 99.0 + bar, close = 100.0 + bar)

    private fun stateAfter(bars: Int, ribbon: EmaWaveRibbonConfig): IndicatorState =
        TopologyHarness(config(ribbon)).use { harness ->
            repeat(bars) { harness.pipeBar(it) }
            harness.store.get(TopologyHarness.STATE_KEY)
        }

    private fun resume(state: IndicatorState, ribbon: EmaWaveRibbonConfig, from: Int, bars: Int): List<GenericRecord> =
        TopologyHarness(config(ribbon)).use { harness ->
            harness.store.put(TopologyHarness.STATE_KEY, state)
            (from until from + bars).forEach { harness.pipeBar(it) }
            harness.rows()
        }

    @Test
    fun `a changed signal EMA period clears the crossover and the trend`() {
        val state = stateAfter(40, periods).apply {
            emaWaveTrend = "BULLISH"
            emaWaveBarsAboveRibbon = 7
            emaWaveCrossoverDirection = "BULLISH"
            emaWaveBarsSinceCrossover = 4
        }

        TopologyHarness(config(periods.copy(signalSlowPeriod = 30))).use { harness ->
            harness.store.put(TopologyHarness.STATE_KEY, state)
            harness.pipeBar(40)

            val after = harness.store.get(TopologyHarness.STATE_KEY)
            assertThat(after.emaWaveCrossoverDirection).isEqualTo("NONE")
            assertThat(after.emaWaveBarsSinceCrossover).isEqualTo(0)
            assertThat(after.emaWaveTrend).isEqualTo("NONE")
            assertThat(after.emaWaveBarsAboveRibbon).isEqualTo(0)
        }
    }
}
