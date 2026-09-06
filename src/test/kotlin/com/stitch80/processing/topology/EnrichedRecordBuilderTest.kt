package com.stitch80.processing.topology

import com.stitch80.processing.serialization.CandleInput
import com.stitch80.processing.state.IndicatorState
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test

/**
 * Universe scale-up plan §4 / Phase 5 task 5.2: `EnrichedRecordBuilder.build` must copy
 * `dataSource` through onto the enriched output unchanged — it is the last hop before the
 * value reaches `enriched_klines` / `enriched_klines_backtest`, so a bug here would silently
 * break the venue/proxy/unknown enforcement even if ingestion and `KlineMapper` are correct.
 */
class EnrichedRecordBuilderTest {

    @Test
    fun `build copies venue dataSource through unchanged`() {
        val record = EnrichedRecordBuilder.build(testCandle(dataSource = "venue"), IndicatorState())

        assertThat(record.get("dataSource").toString()).isEqualTo("venue")
    }

    @Test
    fun `build copies proxy dataSource through unchanged`() {
        val record = EnrichedRecordBuilder.build(testCandle(dataSource = "proxy"), IndicatorState())

        assertThat(record.get("dataSource").toString()).isEqualTo("proxy")
    }

    @Test
    fun `build copies unknown dataSource through unchanged`() {
        val record = EnrichedRecordBuilder.build(testCandle(dataSource = "unknown"), IndicatorState())

        assertThat(record.get("dataSource").toString()).isEqualTo("unknown")
    }

    private fun testCandle(dataSource: String): CandleInput = CandleInput(
        symbol = "BTCUSDT",
        interval = "4h",
        openTime = 1704067200000L,
        closeTime = 1704081599999L,
        open = 42000.50,
        high = 42500.00,
        low = 41800.25,
        close = 42200.75,
        baseVolume = "150.123",
        quoteVolume = "6300000.50",
        numberOfTrades = 2500L,
        isClosed = true,
        dataSource = dataSource
    )
}
