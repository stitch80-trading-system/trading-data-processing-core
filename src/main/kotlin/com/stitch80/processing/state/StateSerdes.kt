package com.stitch80.processing.state

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import org.apache.kafka.common.serialization.Deserializer
import org.apache.kafka.common.serialization.Serde
import org.apache.kafka.common.serialization.Serializer

/**
 * Jackson-based Serde for IndicatorState, used by Kafka Streams state stores.
 */
class IndicatorStateSerde : Serde<IndicatorState> {
    private val mapper: ObjectMapper = jacksonObjectMapper()

    override fun serializer(): Serializer<IndicatorState> = Serializer { _, data ->
        data?.let { mapper.writeValueAsBytes(it) }
    }

    override fun deserializer(): Deserializer<IndicatorState> = Deserializer { _, data ->
        data?.let { mapper.readValue(it, IndicatorState::class.java) }
    }
}
