package com.stitch80.processing.serialization

import mu.KotlinLogging
import org.apache.avro.generic.GenericRecord
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.streams.processor.TimestampExtractor

private val logger = KotlinLogging.logger {}

/**
 * Custom TimestampExtractor that uses the candle's closeTime from the Avro record.
 *
 * Historical data loaded from external APIs often uses wall-clock timestamps
 * (the time the record was produced to Kafka), which are all approximately the same.
 * This causes Kafka Streams to process records in arbitrary order across partitions,
 * breaking the cross-interval state lookups needed for the HTF veto filter.
 *
 * By extracting closeTime from the Avro payload, records are processed in correct
 * chronological order: a 4H candle closing at 08:00 is processed before a 1H candle
 * closing at 09:00, ensuring the state store always has up-to-date HTF indicator values.
 */
class CandleTimestampExtractor : TimestampExtractor {

    override fun extract(record: ConsumerRecord<Any, Any>, partitionTime: Long): Long {
        val value = record.value()
        if (value is GenericRecord) {
            try {
                val closeTime = value["closeTime"]
                if (closeTime is Long && closeTime > 0) {
                    return closeTime
                }
            } catch (e: Exception) {
                logger.warn(e) { "Failed to extract closeTime from record, using partition time" }
            }
        }
        // Fallback: use the previous record's timestamp from this partition
        return if (partitionTime >= 0) partitionTime else record.timestamp()
    }
}
