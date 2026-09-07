package com.stitch80.processing.kafka

import com.stitch80.processing.config.RegistryConfigResolver
import mu.KotlinLogging
import org.apache.avro.generic.GenericRecord
import org.apache.kafka.streams.processor.api.Processor
import org.apache.kafka.streams.processor.api.ProcessorContext
import org.apache.kafka.streams.processor.api.Record
import org.apache.kafka.streams.state.KeyValueStore

private val logger = KotlinLogging.logger {}

/**
 * Writes every `config.instruments` record into the global key-value store that backs
 * [RegistryConfigResolver], and tells the resolver whether the record's `strategyOverrides`
 * actually changed. Kafka Streams' `Topology.addGlobalStore` requires a custom [Processor] --
 * it does not accept a plain store -- which is the only reason this trivial class exists.
 *
 * This is also where [RegistryConfigResolver.attachStore] is called: the global store does not
 * exist as a queryable object until Kafka Streams restores it, which happens as [init] runs on
 * this exact processor (the one `addGlobalStore` connects it to). By the time any candle reaches
 * `IndicatorProcessor`, the global store is guaranteed fully populated -- see the class KDoc on
 * `RegistryConfigResolver` for why that ordering is what makes the registry safe to consult per
 * record at all.
 *
 * A `null` value is a tombstone (the compacted-topic convention `registry_publish.py` uses): the
 * instrument left the active universe. The key is deleted from the store, and the resolver is
 * told via [RegistryConfigResolver.onRecordRemoved] rather than [RegistryConfigResolver.onRecordChanged],
 * so a later lookup falls all the way through to HOCON instead of resolving an empty override.
 */
class RegistryStoreProcessor(
    private val storeName: String,
    private val resolver: RegistryConfigResolver
) : Processor<String, GenericRecord, Void, Void> {

    private lateinit var store: KeyValueStore<String, GenericRecord>

    override fun init(context: ProcessorContext<Void, Void>) {
        store = context.getStateStore(storeName)
        resolver.attachStore(store)
        logger.info { "RegistryStoreProcessor initialized (store=$storeName)" }
    }

    override fun process(record: Record<String, GenericRecord>) {
        val key = record.key()
        val value = record.value()
        val previousOverrides = store.get(key)?.get("strategyOverrides")?.toString()

        if (value == null) {
            store.delete(key)
            resolver.onRecordRemoved(key)
            logger.info { "Registry record tombstoned: $key" }
            return
        }

        store.put(key, value)
        val newOverrides = value.get("strategyOverrides")?.toString() ?: "{}"
        if (newOverrides != previousOverrides) {
            resolver.onRecordChanged(key, newOverrides)
            logger.info { "Registry record changed: $key (generation=${resolver.generation()})" }
        } else {
            resolver.onRecordUnchanged(key)
        }
    }

    companion object {
        const val STORE_NAME = "instrument-registry-store"
    }
}
