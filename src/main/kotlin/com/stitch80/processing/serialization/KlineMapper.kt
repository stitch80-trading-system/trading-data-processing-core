package com.stitch80.processing.serialization

import org.apache.avro.generic.GenericRecord

/**
 * Unified candle representation extracted from either KlineEvent or HistoricalKlineEvent.
 * Both schemas have the same OHLCV fields.
 */
data class CandleInput(
    val symbol: String,
    val interval: String,
    val openTime: Long,
    val closeTime: Long,
    val open: Double,
    val high: Double,
    val low: Double,
    val close: Double,
    val baseVolume: String,
    val quoteVolume: String,
    val numberOfTrades: Long,
    val isClosed: Boolean,
    val dataSource: String
)

/**
 * Maps incoming Avro GenericRecord (from either real-time or historical topics) to CandleInput.
 * Both KlineEvent and HistoricalKlineEvent share the same OHLCV field names.
 */
object KlineMapper {

    fun fromGenericRecord(record: GenericRecord): CandleInput {
        // HistoricalKlineEvent doesn't have isClosed field — treat as always closed
        val isClosed = try {
            record["isClosed"] as? Boolean ?: true
        } catch (_: Exception) {
            true
        }

        // Realtime KlineEvent doesn't have dataSource field — absent or null both mean
        // "unknown" (never "venue"): an unlabelled row must fail safe out of Tier A.
        // Uses toString() rather than an `as? String` cast, like the other string fields
        // below: real Avro deserialization hands back Utf8, not String, for a present value.
        val dataSource = try {
            record["dataSource"]?.toString() ?: "unknown"
        } catch (_: Exception) {
            "unknown"
        }

        return CandleInput(
            symbol = record["symbol"].toString(),
            interval = record["interval"].toString(),
            openTime = record["openTime"] as Long,
            closeTime = record["closeTime"] as Long,
            open = record["open"].toString().toDouble(),
            high = record["high"].toString().toDouble(),
            low = record["low"].toString().toDouble(),
            close = record["close"].toString().toDouble(),
            baseVolume = record["baseVolume"].toString(),
            quoteVolume = record["quoteVolume"].toString(),
            numberOfTrades = record["numberOfTrades"] as Long,
            isClosed = isClosed,
            dataSource = dataSource
        )
    }
}
