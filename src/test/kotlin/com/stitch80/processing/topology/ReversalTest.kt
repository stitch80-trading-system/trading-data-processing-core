package com.stitch80.processing.topology

import com.stitch80.processing.state.IndicatorState
import org.apache.avro.generic.GenericRecord
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test

/** A SELL signal arriving while a long position is open. The signal bar's low is 99.5. */
class ReversalTest {

    @Test
    fun `a reversal bar that crosses the old stop emits the stop exit and then the new entry`() {
        val (rows, state) = reverse("CHANDELIER", oldStop = 99.6)

        assertThat(rows.map { it.get("ewSignal").toString() }).containsExactly("EXIT_LONG", "SELL")
        assertThat(rows.first().get("ewSignalType").toString()).isEqualTo("TRAILING_SL_CHANDELIER")
        assertThat(rows.first().get("ewSlPrice")).isEqualTo(99.6)
        assertOpenedShort(state)
    }

    @Test
    fun `a reversal bar that does not cross the old stop closes the old position by reversal`() {
        val (rows, state) = reverse("CHANDELIER", oldStop = 95.0)

        assertThat(rows.map { it.get("ewSignal").toString() }).containsExactly("EXIT_LONG", "SELL")
        assertThat(rows.first().get("ewSignalType").toString()).isEqualTo("REVERSAL")
        assertThat(rows.first().get("ewSlPrice")).isNull()
        assertOpenedShort(state)
    }

    @Test
    fun `without a trailing stop a reversal emits the new entry only`() {
        val (rows, state) = reverse("NONE", oldStop = 99.6)

        assertThat(rows.map { it.get("ewSignal").toString() }).containsExactly("SELL")
        assertOpenedShort(state)
    }

    private fun reverse(strategy: String, oldStop: Double): Pair<List<GenericRecord>, IndicatorState> =
        TopologyHarness(trailingConfig(strategy)).use { harness ->
            harness.store.put(
                TopologyHarness.STATE_KEY,
                sellReadyState().apply {
                    emaWaveActivePosition = "LONG"
                    emaWaveEntryPrice = 98.0
                    emaWaveHighestHighSinceEntry = 100.0
                    emaWaveLowestLowSinceEntry = 97.0
                    emaWaveInitialSlPrice = 95.0
                    emaWaveCurrentTrailSl = oldStop
                }
            )
            harness.pipeSellBar()
            harness.rows() to harness.store.get(TopologyHarness.STATE_KEY)
        }

    private fun assertOpenedShort(state: IndicatorState) {
        assertThat(state.emaWaveActivePosition).isEqualTo("SHORT")
        assertThat(state.emaWaveEntryPrice).isEqualTo(99.8)
        assertThat(state.emaWaveCurrentTrailSl).isEqualTo(state.emaWaveInitialSlPrice).isGreaterThan(99.8)
    }

    @Test
    fun `a same-direction signal still tests the open position against its stop`() {
        val (rows, state) = signalOnShort(oldStop = 100.5)

        assertThat(rows.map { it.get("ewSignal").toString() }).containsExactly("EXIT_SHORT", "SELL")
        assertThat(rows.first().get("ewSlPrice")).isEqualTo(100.5)
        assertOpenedShort(state)
    }

    @Test
    fun `a same-direction signal replaces a position whose stop is not hit without an exit`() {
        val (rows, state) = signalOnShort(oldStop = 105.0)

        assertThat(rows.map { it.get("ewSignal").toString() }).containsExactly("SELL")
        assertOpenedShort(state)
    }

    @Test
    fun `the price extremes of a new position start at its entry price`() {
        val (_, state) = reverse("STEP_TRAILING", oldStop = 95.0)

        assertThat(state.emaWaveHighestHighSinceEntry).isEqualTo(99.8)
        assertThat(state.emaWaveLowestLowSinceEntry).isEqualTo(99.8)
    }

    private fun signalOnShort(oldStop: Double): Pair<List<GenericRecord>, IndicatorState> =
        TopologyHarness(trailingConfig("CHANDELIER")).use { harness ->
            harness.store.put(
                TopologyHarness.STATE_KEY,
                sellReadyState().apply {
                    emaWaveActivePosition = "SHORT"
                    emaWaveEntryPrice = 100.2
                    emaWaveHighestHighSinceEntry = 100.2
                    emaWaveLowestLowSinceEntry = 100.2
                    emaWaveInitialSlPrice = 105.0
                    emaWaveCurrentTrailSl = oldStop
                }
            )
            harness.pipeSellBar()
            harness.rows() to harness.store.get(TopologyHarness.STATE_KEY)
        }
}
