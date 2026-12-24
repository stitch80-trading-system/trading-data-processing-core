package com.stitch80.processing.topology

import com.stitch80.processing.metrics.MetricsServer
import com.stitch80.processing.metrics.SkipReason
import com.stitch80.processing.config.AppConfig
import com.stitch80.processing.state.EmaWaveSwingCandle
import com.stitch80.processing.state.IndicatorState
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import java.time.Clock
import java.time.Instant
import java.time.ZoneOffset

/** A record with implausible times must not move a series' position in time. */
class CandleTimeValidationTest {

    private val metrics = MetricsServer(AppConfig.load().metrics)

    @Test
    fun `a far-future closed record is skipped and the next candle is processed`() {
        TopologyHarness(metricsServer = metrics).use { harness ->
            harness.bar(0)
            harness.bar(FAR_FUTURE)
            harness.bar(1)

            assertThat(harness.processed()).containsExactly(TopologyHarness.openTime(0), TopologyHarness.openTime(1))
            assertThat(invalid()).isEqualTo(1.0)
        }
    }

    @Test
    fun `a far-future open update neither flushes nor replaces the buffered candle`() {
        TopologyHarness().use { harness ->
            harness.bar(0, isClosed = false)
            harness.bar(FAR_FUTURE, isClosed = false)

            assertThat(harness.processed()).isEmpty()
            assertThat(harness.state().bufferedCandleOpenTime).isEqualTo(TopologyHarness.openTime(0))

            harness.bar(1, isClosed = false)
            assertThat(harness.processed()).containsExactly(TopologyHarness.openTime(0))
        }
    }

    @Test
    fun `the backtest branch skips a far-future record too`() {
        TopologyHarness(backtest = true).use { harness ->
            harness.bar(FAR_FUTURE)
            harness.bar(0)

            assertThat(harness.processed()).containsExactly(TopologyHarness.openTime(0))
        }
    }

    @Test
    fun `a record without a positive open time and a later close time is skipped`() {
        TopologyHarness(metricsServer = metrics).use { harness ->
            val openTime = TopologyHarness.openTime(0)
            for (isClosed in listOf(true, false)) {
                harness.pipeTimes(0, 1000, isClosed)
                harness.pipeTimes(-1, 1000, isClosed)
                harness.pipeTimes(openTime, openTime, isClosed)
                harness.pipeTimes(openTime, openTime - 1, isClosed)
            }

            assertThat(harness.processed()).isEmpty()
            assertThat(harness.store.get(TopologyHarness.STATE_KEY)).isNull()
            assertThat(invalid()).isEqualTo(8.0)
        }
    }

    @Test
    fun `an open time up to the tolerance ahead of the clock is accepted`() {
        val tolerance = AppConfig.load().kafka.maxFutureSkewMs
        val now = TopologyHarness.openTime(5) - tolerance
        TopologyHarness(clock = Clock.fixed(Instant.ofEpochMilli(now), ZoneOffset.UTC)).use { harness ->
            harness.pipeTimes(now + tolerance + 1, now + tolerance + 1000)
            harness.bar(5)

            assertThat(harness.processed()).containsExactly(now + tolerance)
        }
    }

    @Test
    fun `a stored last processed time in the future is ignored`() {
        for (isClosed in listOf(true, false)) {
            TopologyHarness().use { harness ->
                val future = TopologyHarness.openTime(FAR_FUTURE)
                harness.store.put(
                    TopologyHarness.STATE_KEY,
                    IndicatorState(
                        lastClosedOpenTime = future,
                        emaWaveSwingCandleWindow = mutableListOf(EmaWaveSwingCandle(future, 101.0, 99.0))
                    )
                )

                harness.bar(0, isClosed = isClosed)
                harness.bar(1, isClosed = isClosed)

                assertThat(harness.processed().first()).isEqualTo(TopologyHarness.openTime(0))
                assertThat(harness.state().lastClosedOpenTime).isLessThan(future)
            }
        }
    }

    @Test
    fun `a buffered candle dated in the future is discarded`() {
        for (isClosed in listOf(true, false)) {
            TopologyHarness().use { harness ->
                harness.store.put(
                    TopologyHarness.STATE_KEY,
                    IndicatorState(
                        bufferedCandleOpenTime = TopologyHarness.openTime(FAR_FUTURE),
                        bufferedCandleCloseTime = TopologyHarness.closeTime(FAR_FUTURE),
                        bufferedCandleOpen = 100.0,
                        bufferedCandleHigh = 101.0,
                        bufferedCandleLow = 99.0,
                        bufferedCandleClose = 100.0
                    )
                )

                harness.bar(0, isClosed = isClosed)
                harness.bar(1, isClosed = isClosed)

                assertThat(harness.processed().first()).isEqualTo(TopologyHarness.openTime(0))
                assertThat(harness.state().bufferedCandleOpenTime).isLessThan(TopologyHarness.openTime(FAR_FUTURE))
            }
        }
    }

    @Test
    fun `a replay whose reset record has invalid times still starts from a clean state`() {
        TopologyHarness(backtest = true, metricsServer = metrics).use { harness ->
            (0..9).forEach { harness.bar(it) }
            harness.rows()

            val warmup = listOf(IndicatorProcessor.WARMUP_HEADER)
            harness.pipeTimes(0, 1000, headers = warmup + IndicatorProcessor.RESET_STATE_HEADER)
            (0..9).forEach { harness.pipe(it, high = 101.0, low = 99.0, close = 100.0, headers = warmup) }

            assertThat(harness.processed()).containsExactlyElementsOf((0..9).map { TopologyHarness.openTime(it) })
            assertThat(harness.state().barIndex).isEqualTo(10)
            assertThat(invalid()).isEqualTo(1.0)
            assertThat(metrics.processing.skipped(SkipReason.STALE).count()).isEqualTo(0.0)
        }
    }

    private fun invalid(): Double? =
        metrics.registry.find("processing.candles.total").tag("reason", "invalid_time").counter()?.count()

    @Test
    fun `a clock running behind does not discard a recent last processed time`() {
        val lagging = Clock.fixed(Instant.ofEpochMilli(TopologyHarness.closeTime(45)), ZoneOffset.UTC)
        TopologyHarness(clock = lagging).use { harness ->
            val last = TopologyHarness.openTime(59)
            harness.store.put(
                TopologyHarness.STATE_KEY,
                IndicatorState(
                    lastClosedOpenTime = last,
                    emaWaveSwingCandleWindow = mutableListOf(EmaWaveSwingCandle(last, 101.0, 99.0))
                )
            )

            (40..45).forEach { harness.bar(it) }

            assertThat(harness.processed()).isEmpty()
            assertThat(harness.state().lastClosedOpenTime).isEqualTo(last)
        }
    }

    private fun TopologyHarness.bar(bar: Int, isClosed: Boolean = true) =
        pipe(bar, high = 101.0, low = 99.0, close = 100.0, isClosed = isClosed)

    private fun TopologyHarness.processed(): List<Long> = rows().map { it.get("openTime") as Long }

    private fun TopologyHarness.state(): IndicatorState = store.get(TopologyHarness.STATE_KEY)

    private companion object {
        const val FAR_FUTURE = 100_000
    }
}
