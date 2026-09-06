package com.stitch80.processing.serialization

import org.apache.avro.Schema
import org.apache.avro.SchemaBuilder
import org.apache.avro.generic.GenericData
import org.apache.avro.generic.GenericRecord
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test

/**
 * Universe scale-up plan §4 / Phase 5 task 5.2: `dataSource` is the enforcement mechanism for
 * the three-tier evidence model — a proxy row must never be labelled `venue`. It is set at
 * ingestion and only ever carried through here, never derived from symbol/topic. The one piece
 * of actual logic in that pipeline is this mapping, so it is pinned directly:
 *
 * - present and non-null -> passed through verbatim ("venue" / "proxy")
 * - present but null -> "unknown" (deliberate: an explicit null must still fail safe)
 * - absent from the schema entirely -> "unknown" (realtime `KlineEvent` carries no such field,
 *   and a direct `record["dataSource"]` throws for a field the schema doesn't declare — same
 *   defensive idiom already used for `isClosed` just above it in [KlineMapper])
 */
class KlineMapperTest {

    @Test
    fun `fromGenericRecord returns venue when the field is present`() {
        val record = candleRecord(includeDataSourceField = true, dataSource = "venue")

        val candle = KlineMapper.fromGenericRecord(record)

        assertThat(candle.dataSource).isEqualTo("venue")
    }

    @Test
    fun `fromGenericRecord passes proxy through unchanged`() {
        val record = candleRecord(includeDataSourceField = true, dataSource = "proxy")

        val candle = KlineMapper.fromGenericRecord(record)

        assertThat(candle.dataSource).isEqualTo("proxy")
    }

    @Test
    fun `fromGenericRecord returns unknown when the field is absent from the record (realtime-style schema)`() {
        val record = candleRecord(includeDataSourceField = false)

        val candle = KlineMapper.fromGenericRecord(record)

        assertThat(candle.dataSource).isEqualTo("unknown")
    }

    @Test
    fun `fromGenericRecord returns unknown when the field is present but null`() {
        val record = candleRecord(includeDataSourceField = true, dataSource = null)

        val candle = KlineMapper.fromGenericRecord(record)

        assertThat(candle.dataSource).isEqualTo("unknown")
    }

    /** Other fields must be unaffected by the new dataSource handling. */
    @Test
    fun `fromGenericRecord still maps the rest of the candle correctly`() {
        val record = candleRecord(includeDataSourceField = true, dataSource = "venue")

        val candle = KlineMapper.fromGenericRecord(record)

        assertThat(candle.symbol).isEqualTo("BTCUSDT")
        assertThat(candle.interval).isEqualTo("4h")
        assertThat(candle.openTime).isEqualTo(1704067200000L)
        assertThat(candle.closeTime).isEqualTo(1704081599999L)
        assertThat(candle.close).isEqualTo(42200.75)
        assertThat(candle.isClosed).isTrue()
    }

    private fun candleRecord(includeDataSourceField: Boolean, dataSource: String? = null): GenericRecord {
        val fields = SchemaBuilder.record("TestKlineEvent").fields()
            .requiredString("symbol")
            .requiredString("interval")
            .requiredLong("openTime")
            .requiredLong("closeTime")
            .requiredString("open")
            .requiredString("high")
            .requiredString("low")
            .requiredString("close")
            .requiredString("baseVolume")
            .requiredString("quoteVolume")
            .requiredLong("numberOfTrades")

        // No isClosed field either — this mirrors HistoricalKlineEvent, which is the schema
        // that actually needs the absent-field fallback for BOTH fields in production.
        val schema: Schema = if (includeDataSourceField) {
            fields.optionalString("dataSource").endRecord()
        } else {
            fields.endRecord()
        }

        return GenericData.Record(schema).apply {
            put("symbol", "BTCUSDT")
            put("interval", "4h")
            put("openTime", 1704067200000L)
            put("closeTime", 1704081599999L)
            put("open", "42000.50")
            put("high", "42500.00")
            put("low", "41800.25")
            put("close", "42200.75")
            put("baseVolume", "150.123")
            put("quoteVolume", "6300000.50")
            put("numberOfTrades", 2500L)
            if (includeDataSourceField) {
                put("dataSource", dataSource)
            }
        }
    }
}
