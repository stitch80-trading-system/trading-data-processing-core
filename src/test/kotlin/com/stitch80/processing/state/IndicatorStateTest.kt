package com.stitch80.processing.state

import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test

/**
 * `bufferedCandleDataSource` was added to [IndicatorState] alongside the `bufferAndDetectClose`
 * provenance fix (uncommitted as of 2026-09-06) so the buffered candle's own `dataSource` label
 * survives until the candle closes, instead of being overwritten by whichever later candle
 * triggers the close.
 *
 * Two properties matter for that field specifically, beyond the behavioral coverage in
 * [com.stitch80.processing.topology.IndicatorProcessorBufferedCloseDataSourceTest]:
 *
 * - it must default to `"unknown"` — fail-safe, per the three-tier evidence model
 *   (`devops/docker/init-scripts/005-add-data-source.sql`) — never to `"venue"` or blank, so a
 *   freshly-created state can never accidentally assert a trustworthy label it hasn't earned.
 * - it must round-trip through [IndicatorStateSerde], since `IndicatorState` is JSON-serialized
 *   into a Kafka Streams changelog topic (`@JsonIgnoreProperties(ignoreUnknown = true)` on the
 *   class exists precisely because that JSON is read back after restarts/rebalances). A field
 *   that silently failed to (de)serialize would quietly revert to the class default on every
 *   restart, reintroducing the provenance bug this field exists to fix.
 */
class IndicatorStateTest {

    @Test
    fun `bufferedCandleDataSource defaults to unknown, not venue or empty`() {
        val state = IndicatorState()

        assertThat(state.bufferedCandleDataSource).isEqualTo("unknown")
    }

    @Test
    fun `bufferedCandleDataSource survives an IndicatorStateSerde round-trip`() {
        val serde = IndicatorStateSerde()
        val original = IndicatorState().apply { bufferedCandleDataSource = "proxy" }

        val bytes = serde.serializer().serialize("indicator-state-changelog", original)
        val restored = serde.deserializer().deserialize("indicator-state-changelog", bytes)

        assertThat(restored).isNotNull()
        assertThat(restored!!.bufferedCandleDataSource).isEqualTo("proxy")
    }
}
