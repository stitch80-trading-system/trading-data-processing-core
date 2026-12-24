package com.stitch80.processing.topology

import com.stitch80.processing.config.AppConfig
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import java.time.Clock
import java.time.Instant
import java.time.ZoneOffset

/** Only a signal from a candle that closed recently is forwarded to the signals topic. */
class SignalAgeGuardTest {

    private val config = AppConfig.load().let { it.copy(emaWave = it.emaWave.copy(forwardSignals = true)) }

    @Test
    fun `a signal from a candle that has just closed is forwarded`() {
        assertThat(signalsAt(TopologyHarness.closeTime(0) + 1_000)).hasSize(1)
    }

    @Test
    fun `a signal from a candle that closed longer ago than the age limit is not forwarded`() {
        assertThat(signalsAt(TopologyHarness.closeTime(0) + config.kafka.maxSignalAgeMs + 1)).isEmpty()
    }

    @Test
    fun `a signal from a closed candle whose close time is ahead of the clock is not forwarded`() {
        val now = TopologyHarness.openTime(0) + 1_000
        assertThat(TopologyHarness.closeTime(0) - now).isGreaterThan(config.kafka.maxFutureSkewMs)

        assertThat(signalsAt(now)).isEmpty()
    }

    /** Signals forwarded for a SELL candle (bar 0) processed when the clock reads [nowMs]. */
    private fun signalsAt(nowMs: Long) =
        TopologyHarness(config, clock = Clock.fixed(Instant.ofEpochMilli(nowMs), ZoneOffset.UTC)).use { harness ->
            harness.store.put(TopologyHarness.STATE_KEY, sellReadyState())
            harness.pipeSellBar(0)
            assertThat(harness.rows().map { it.get("ewSignal")?.toString() }).containsExactly("SELL")
            harness.signals()
        }
}
