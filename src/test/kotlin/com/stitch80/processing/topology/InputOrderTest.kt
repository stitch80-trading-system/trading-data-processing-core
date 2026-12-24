package com.stitch80.processing.topology

import ch.qos.logback.classic.Level
import ch.qos.logback.classic.Logger
import ch.qos.logback.classic.spi.ILoggingEvent
import ch.qos.logback.core.read.ListAppender
import com.stitch80.processing.metrics.MetricsServer
import com.stitch80.processing.metrics.SkipReason
import com.stitch80.processing.config.AppConfig
import com.stitch80.processing.state.EmaWaveSwingCandle
import com.stitch80.processing.state.IndicatorState
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.slf4j.LoggerFactory
import java.io.File
import java.time.OffsetDateTime
import java.time.format.DateTimeFormatter

/** Each candle of a series is processed once, in order, whatever the producer repeats or replays. */
class InputOrderTest {

    private val warmup = listOf(IndicatorProcessor.WARMUP_HEADER)
    private val firstWarmup = warmup + IndicatorProcessor.RESET_STATE_HEADER

    private companion object {
        val TIME_FORMAT: DateTimeFormatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ssX")
    }

    @Test
    fun `a closed record supersedes the buffered partial of the same candle`() {
        val metrics = MetricsServer(AppConfig.load().metrics)
        TopologyHarness(metricsServer = metrics).use { harness ->
            harness.bar(0, close = 100.0, isClosed = false)
            harness.bar(0, close = 101.0)
            harness.bar(1, close = 102.0, isClosed = false)
            harness.bar(2, close = 103.0, isClosed = false)

            assertThat(harness.processed()).containsExactly(0 to 101.0, 1 to 102.0)
            assertThat(harness.barIndex()).isEqualTo(2)
            // The partial is discarded, not processed and then rejected as stale
            assertThat(metrics.processing.skipped(SkipReason.STALE).count()).isEqualTo(0.0)
        }
    }

    @Test
    fun `a closed record for a later candle discards the buffered partial`() {
        TopologyHarness().use { harness ->
            harness.bar(1, close = 100.0, isClosed = false)
            harness.bar(2, close = 101.0)
            harness.bar(3, close = 102.0, isClosed = false)

            assertThat(harness.processed()).containsExactly(2 to 101.0)
        }
    }

    @Test
    fun `an open record older than the buffered candle is dropped`() {
        TopologyHarness().use { harness ->
            listOf(5, 3, 5, 6).forEach { harness.bar(it, close = 100.0 + it, isClosed = false) }

            assertThat(harness.processed()).containsExactly(5 to 105.0)
            assertThat(harness.barIndex()).isEqualTo(1)
        }
    }

    @Test
    fun `repeated and older closed records are dropped and counted as stale`() {
        val metrics = MetricsServer(AppConfig.load().metrics)
        TopologyHarness(metricsServer = metrics).use { harness ->
            listOf(0, 1, 1, 0).forEach { harness.bar(it, close = 100.0 + it) }
            harness.bar(1, close = 101.0, isClosed = false)

            assertThat(harness.processed()).containsExactly(0 to 100.0, 1 to 101.0)
            assertThat(harness.barIndex()).isEqualTo(2)
            assertThat(metrics.registry.find("processing.candles.total").tag("reason", "stale").counter()?.count())
                .isEqualTo(3.0)
        }
    }

    @Test
    fun `the backtest branch drops a repeated closed record`() {
        TopologyHarness(backtest = true).use { harness ->
            harness.bar(0, close = 100.0)
            harness.bar(0, close = 100.0)

            assertThat(harness.processed()).containsExactly(0 to 100.0)
        }
    }

    @Test
    fun `state saved without a last processed time takes it from the swing window`() {
        TopologyHarness().use { harness ->
            harness.store.put(
                TopologyHarness.STATE_KEY,
                IndicatorState(
                    barIndex = 4,
                    emaWaveSwingCandleWindow = mutableListOf(
                        EmaWaveSwingCandle(openTime = TopologyHarness.openTime(3), high = 101.0, low = 99.0)
                    )
                )
            )

            harness.bar(3, close = 100.0)
            harness.bar(4, close = 100.0)

            assertThat(harness.processed()).containsExactly(4 to 100.0)
        }
    }

    @Test
    fun `candles closed while the producer was down are caught up from warmup records`() {
        TopologyHarness().use { harness ->
            seriesInterruptedAtBar10(harness)

            (7..12).forEach { harness.bar(it, close = 100.0 + it, headers = if (it == 7) firstWarmup else warmup) }
            harness.bar(13, close = 113.0, isClosed = false)

            assertThat(harness.processed()).containsExactly(10 to 110.0, 11 to 111.0, 12 to 112.0)
            assertThat(harness.barIndex()).isEqualTo(13)
            assertThat(harness.store.get(TopologyHarness.STATE_KEY).bufferedCandleOpenTime)
                .isEqualTo(TopologyHarness.openTime(13))
        }
    }

    @Test
    fun `candles backfilled as open records are caught up once each`() {
        TopologyHarness().use { harness ->
            seriesInterruptedAtBar10(harness)

            (7..13).forEach { harness.bar(it, close = 100.0 + it, isClosed = false) }

            assertThat(harness.processed()).containsExactly(10 to 110.0, 11 to 111.0, 12 to 112.0)
            assertThat(harness.barIndex()).isEqualTo(13)
        }
    }

    @Test
    fun `a buffered candle without a usable close time takes the incoming record's timestamp`() {
        for (closeTime in listOf(0L, -1L)) {
            TopologyHarness().use { harness ->
                harness.store.put(
                    TopologyHarness.STATE_KEY,
                    IndicatorState(
                        bufferedCandleOpenTime = TopologyHarness.openTime(0),
                        bufferedCandleCloseTime = closeTime,
                        bufferedCandleOpen = 100.0,
                        bufferedCandleHigh = 101.0,
                        bufferedCandleLow = 99.0,
                        bufferedCandleClose = 100.0
                    )
                )

                harness.bar(1, close = 100.0, isClosed = false)

                assertThat(harness.output().single().timestamp()).isEqualTo(TopologyHarness.closeTime(1))
            }
        }
    }

    @Test
    fun `candles missing between the last processed one and a replay are counted and warned about once`() {
        val metrics = MetricsServer(AppConfig.load().metrics)
        val events = capturingLogs {
            TopologyHarness(metricsServer = metrics).use { harness ->
                seriesInterruptedAtBar10(harness)

                (14..16).forEach { harness.bar(it, close = 100.0 + it, headers = warmup) }

                assertThat(harness.processed()).containsExactly(14 to 114.0, 15 to 115.0, 16 to 116.0)
            }
        }

        assertThat(metrics.gaps()).isEqualTo(1.0)
        val warning = events.single { it.level == Level.WARN }.formattedMessage
        assertThat(warning).contains(
            TopologyHarness.STATE_KEY, "${TopologyHarness.openTime(9)}", "${TopologyHarness.openTime(14)}"
        )
    }

    @Test
    fun `contiguous input, the golden slice included, reports no gap`() {
        val slice = File("src/test/resources/golden/btcusdt_4h_slice.csv").readLines().drop(1).filter { it.isNotBlank() }
        val times = slice.map { OffsetDateTime.parse(it.substringBefore(","), TIME_FORMAT).toInstant().toEpochMilli() }
        val metrics = MetricsServer(AppConfig.load().metrics)

        TopologyHarness(metricsServer = metrics).use { harness ->
            times.forEach { time ->
                // Keeps the spacing of the real open times
                harness.bar(((time - times.first()) / (4 * 60 * 60 * 1000L)).toInt(), close = 100.0)
            }
        }

        assertThat(metrics.candlesProcessed.count()).isEqualTo(slice.size.toDouble())
        assertThat(metrics.gaps()).isEqualTo(0.0)
    }

    @Test
    fun `a stale warmup record is logged at debug only`() {
        val events = capturingLogs {
            TopologyHarness().use { harness ->
                repeat(2) { harness.bar(0, close = 100.0, headers = warmup) }
            }
        }

        assertThat(events.filter { it.level == Level.WARN }).isEmpty()
        assertThat(events.filter { it.level == Level.DEBUG }.map { it.formattedMessage })
            .anyMatch { it.startsWith("Dropping stale candle") }
    }

    @Test
    fun `a stale record without the warmup header is warned about with the number dropped`() {
        val events = capturingLogs {
            TopologyHarness().use { harness ->
                (0..1).forEach { harness.bar(it, close = 100.0) }
                harness.bar(0, close = 100.0, headers = warmup)
                harness.bar(1, close = 100.0)
            }
        }

        assertThat(events.single { it.level == Level.WARN }.formattedMessage)
            .startsWith("Dropped 1 repeated or out-of-order candle record(s)")
            .contains("openTime=${TopologyHarness.openTime(1)}")
    }

    private fun MetricsServer.gaps(): Double? = registry.find("processing.candles.gaps").counter()?.count()

    /** The processor's log events at every level while [block] runs. */
    private fun capturingLogs(block: () -> Unit): List<ILoggingEvent> {
        val logger = LoggerFactory.getLogger(IndicatorProcessor::class.java.name) as Logger
        val appender = ListAppender<ILoggingEvent>().apply { start() }
        val previousLevel = logger.level
        logger.level = Level.DEBUG
        logger.addAppender(appender)
        try {
            block()
        } finally {
            logger.detachAppender(appender)
            logger.level = previousLevel
        }
        return appender.list
    }

    /** Bars 0..9 processed, bar 10 buffered half-formed. Leaves the output topic drained. */
    private fun seriesInterruptedAtBar10(harness: TopologyHarness) {
        (0..9).forEach { harness.bar(it, close = 100.0 + it) }
        harness.bar(10, close = 50.0, isClosed = false)
        harness.output()
    }

    private fun TopologyHarness.bar(
        bar: Int,
        close: Double,
        isClosed: Boolean = true,
        headers: List<String> = emptyList()
    ) = pipe(bar, high = close + 1, low = close - 1, close = close, isClosed = isClosed, headers = headers)

    /** The emitted candles as (bar number, close). */
    private fun TopologyHarness.processed(): List<Pair<Int, Double>> = rows().map { row ->
        val bar = (0..20).first { TopologyHarness.openTime(it) == row.get("openTime") }
        bar to row.get("close").toString().toDouble()
    }

    private fun TopologyHarness.barIndex(): Long = store.get(TopologyHarness.STATE_KEY).barIndex
}
