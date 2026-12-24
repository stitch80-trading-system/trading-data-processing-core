package com.stitch80.processing.topology

import com.stitch80.processing.state.IndicatorState
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.within
import org.junit.jupiter.api.Test

/**
 * A bar is tested against the stop carried over from the previous bar; its own high and low only
 * move the stop used on the next one. Every case here has a first bar whose new stop would lie
 * inside that same bar's range.
 */
class TrailingStopOrderTest {

    // ATR after the first bar: thirteen true ranges of 1 and one of 7
    private val atr = 20.0 / 14

    @Test
    fun `ribbon trail, long`() = assertLong("RIBBON_TRAIL", newStop = (103.0 * 2 + 104.0 * 33) / 35 - 0.5 * atr)

    @Test
    fun `ribbon trail, short`() = assertShort("RIBBON_TRAIL", newStop = (97.0 * 2 + 96.0 * 33) / 35 + 0.5 * atr)

    @Test
    fun `EMA21 trail, long`() = assertLong("EMA21_TRAIL", newStop = (108.0 * 2 + 104.0 * 20) / 22)

    @Test
    fun `EMA21 trail, short`() = assertShort("EMA21_TRAIL", newStop = (92.0 * 2 + 96.0 * 20) / 22)

    @Test
    fun `step trailing, long`() = assertLong("STEP_TRAILING", newStop = 105.0)

    @Test
    fun `step trailing, short`() = assertShort("STEP_TRAILING", newStop = 95.0)

    @Test
    fun `chandelier, long`() = assertLong("CHANDELIER", newStop = 110.0 - 3 * atr)

    @Test
    fun `chandelier, short`() = assertShort("CHANDELIER", newStop = 90.0 + 3 * atr)

    @Test
    fun `an exit is filled at the carried-over stop, not at the one this bar would have set`() {
        TopologyHarness(trailingConfig("CHANDELIER")).use { harness ->
            harness.store.put(TopologyHarness.STATE_KEY, longPositionState().apply { emaWaveCurrentTrailSl = 104.0 })

            harness.pipe(0, high = 110.0, low = 103.0, close = 108.0)

            val row = harness.rows().single()
            assertThat(row.get("ewSignal").toString()).isEqualTo("EXIT_LONG")
            assertThat(row.get("ewSlPrice")).isEqualTo(104.0)
        }
    }

    @Test
    fun `a long whose bar opens through the stop exits at the open`() {
        assertGap(longPositionState().apply { emaWaveCurrentTrailSl = 105.0 }, open = 101.0, high = 102.0, low = 100.5)
    }

    @Test
    fun `a short whose bar opens through the stop exits at the open`() {
        assertGap(shortPositionState().apply { emaWaveCurrentTrailSl = 95.0 }, open = 99.0, high = 99.5, low = 98.0)
    }

    private fun assertGap(state: IndicatorState, open: Double, high: Double, low: Double) {
        TopologyHarness(trailingConfig("STEP_TRAILING")).use { harness ->
            harness.store.put(TopologyHarness.STATE_KEY, state)

            harness.pipe(0, high = high, low = low, close = open, open = open)

            assertThat(harness.rows().single().get("ewSlPrice")).isEqualTo(open)
        }
    }

    private fun assertLong(strategy: String, newStop: Double) {
        TopologyHarness(trailingConfig(strategy)).use { harness ->
            harness.store.put(TopologyHarness.STATE_KEY, longPositionState())

            harness.pipe(0, high = 110.0, low = 103.0, close = 108.0)
            assertSurvived(harness, newStop)

            harness.pipe(1, high = 107.0, low = 102.0, close = 103.0, open = 107.0)
            assertExit(harness, "EXIT_LONG", strategy, newStop)
        }
    }

    private fun assertShort(strategy: String, newStop: Double) {
        TopologyHarness(trailingConfig(strategy)).use { harness ->
            harness.store.put(TopologyHarness.STATE_KEY, shortPositionState())

            harness.pipe(0, high = 97.0, low = 90.0, close = 92.0)
            assertSurvived(harness, newStop)

            harness.pipe(1, high = 98.0, low = 93.0, close = 97.0, open = 93.0)
            assertExit(harness, "EXIT_SHORT", strategy, newStop)
        }
    }

    private fun assertSurvived(harness: TopologyHarness, newStop: Double) {
        assertThat(harness.rows().single().get("ewSignal")).isNull()
        assertThat(harness.store.get(TopologyHarness.STATE_KEY).emaWaveCurrentTrailSl).isCloseTo(newStop, within(1e-9))
    }

    private fun assertExit(harness: TopologyHarness, signal: String, strategy: String, stop: Double) {
        val row = harness.rows().single()
        assertThat(row.get("ewSignal").toString()).isEqualTo(signal)
        assertThat(row.get("ewSignalType").toString()).isEqualTo("TRAILING_SL_$strategy")
        assertThat(row.get("ewSlPrice") as Double).isCloseTo(stop, within(1e-9))
        assertThat(harness.store.get(TopologyHarness.STATE_KEY).emaWaveActivePosition).isEqualTo("NONE")
    }
}
