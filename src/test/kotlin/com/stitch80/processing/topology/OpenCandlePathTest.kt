package com.stitch80.processing.topology

import com.stitch80.processing.state.IndicatorState
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test

/** The path for candles with `isClosed = false`, which are buffered until the next one opens. */
class OpenCandlePathTest {

    private val resetHeaders = listOf(IndicatorProcessor.WARMUP_HEADER, IndicatorProcessor.RESET_STATE_HEADER)

    @Test
    fun `a warmup reset on an open candle is not undone by the state loaded before it`() {
        TopologyHarness(backtest = true).use { harness ->
            harness.store.put(
                TopologyHarness.STATE_KEY,
                IndicatorState(
                    barIndex = 50,
                    bufferedCandleOpenTime = TopologyHarness.openTime(0),
                    bufferedCandleCloseTime = TopologyHarness.closeTime(0),
                    bufferedCandleOpen = 100.0,
                    bufferedCandleHigh = 101.0,
                    bufferedCandleLow = 99.0,
                    bufferedCandleClose = 100.0
                )
            )

            harness.pipe(5, high = 101.0, low = 99.0, close = 100.0, isClosed = false, headers = resetHeaders)

            val state = harness.store.get(TopologyHarness.STATE_KEY)
            assertThat(state.barIndex).isEqualTo(0)
            assertThat(state.bufferedCandleOpenTime).isEqualTo(TopologyHarness.openTime(5))
            assertThat(harness.output()).describedAs("the cleared buffer must not be processed").isEmpty()
        }
    }

    @Test
    fun `a warmup reset on an open candle clears the state when nothing is buffered`() {
        TopologyHarness(backtest = true).use { harness ->
            harness.store.put(TopologyHarness.STATE_KEY, IndicatorState(barIndex = 50))

            harness.pipe(5, high = 101.0, low = 99.0, close = 100.0, isClosed = false, headers = resetHeaders)

            assertThat(harness.store.get(TopologyHarness.STATE_KEY).barIndex).isEqualTo(0)
        }
    }

    @Test
    fun `the record for a buffered candle carries that candle's timestamp`() {
        TopologyHarness().use { harness ->
            harness.pipe(0, high = 101.0, low = 99.0, close = 100.0, isClosed = false)
            harness.pipe(1, high = 101.0, low = 99.0, close = 100.0, isClosed = false)

            val record = harness.output().single()
            assertThat(record.value().get("closeTime")).isEqualTo(TopologyHarness.closeTime(0))
            assertThat(record.timestamp()).isEqualTo(TopologyHarness.closeTime(0))
        }
    }
}
