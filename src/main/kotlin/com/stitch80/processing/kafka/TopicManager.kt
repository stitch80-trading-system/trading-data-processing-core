package com.stitch80.processing.kafka

import mu.KotlinLogging
import org.apache.kafka.clients.admin.AdminClient
import org.apache.kafka.clients.admin.AdminClientConfig
import org.apache.kafka.clients.admin.NewTopic
import java.util.*
import org.apache.kafka.common.config.TopicConfig as KafkaTopicConfig

private val logger = KotlinLogging.logger {}

/**
 * Ensures required Kafka topics exist before Kafka Streams starts.
 *
 * On startup:
 *   1. Fetches the list of existing topics from the broker.
 *   2. Creates any missing topics with the specified configuration.
 *   3. Leaves existing topics untouched.
 */
object TopicManager {

    fun ensureTopicsExist(
        bootstrapServers: String,
        requiredTopics: List<String>,
        partitions: Int = 3,
        replicationFactor: Short = 1,
        retentionMs: Long = 604800000, // 7 days
        cleanupPolicy: String = "delete"
    ) {
        logger.info { "Checking Kafka topics — required: $requiredTopics" }

        val props = Properties().apply {
            put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers)
        }

        AdminClient.create(props).use { admin ->
            val existingTopics: Set<String> = admin.listTopics().names().get().toSet()
            val missing = requiredTopics.filterNot { it in existingTopics }

            if (missing.isEmpty()) {
                logger.info { "All ${requiredTopics.size} topic(s) already exist, nothing to create" }
                return
            }

            logger.info { "Creating ${missing.size} missing topic(s): $missing" }
            val newTopics = missing.map { topicName ->
                if (cleanupPolicy == "compact") {
                    // No retention.ms here, ever -- see compactedTopicSpec's own doc.
                    compactedTopicSpec(topicName, partitions, replicationFactor)
                } else {
                    NewTopic(topicName, partitions, replicationFactor).configs(
                        mapOf(
                            KafkaTopicConfig.RETENTION_MS_CONFIG to retentionMs.toString(),
                            KafkaTopicConfig.CLEANUP_POLICY_CONFIG to cleanupPolicy,
                        )
                    )
                }
            }

            val results = admin.createTopics(newTopics)

            var successCount = 0
            var failCount = 0
            for (topicName in missing) {
                try {
                    val future = results.values()[topicName]
                    checkNotNull(future) {
                        "No result returned for topic '$topicName'"
                    }
                    future.get() // blocks until created; throws on failure (returns Void/null on success)
                    logger.info { "Created topic '$topicName'" }
                    successCount++
                } catch (e: Exception) {
                    logger.error(e) { "Failed to create topic '$topicName'" }
                    failCount++
                }
            }

            check(failCount <= 0) {
                "Topic provisioning failed: $failCount topic(s) could not be created. " +
                        "Check broker connectivity and permissions."
            }

            logger.info { "Topic provisioning complete — created $successCount topic(s)" }
        }
    }

    /**
     * A [NewTopic] spec for a compacted config topic: `cleanup.policy=compact`, and no
     * `retention.ms` at all -- not even an explicit "unlimited" value. Retention and
     * compaction interact: a retention.ms on a compacted topic still deletes tombstoned
     * (and non-tombstoned) records once they age past it, which is exactly the failure
     * a config topic like `config.instruments` must never have -- an engine that restarts
     * after the retention window would find its global store missing every instrument
     * whose record aged out, indistinguishable from that instrument having been removed
     * from the universe.
     *
     * Both the engine (via `ensureTopicsExist(cleanupPolicy = "compact")`) and the
     * registry publisher (Python, `registry_publish.py`) can create `config.instruments`,
     * and whichever runs first wins -- `ensureTopicsExist` leaves an existing topic
     * untouched. The two configs must therefore be identical: 1 partition, compact, no
     * retention.ms. This function is the one place that shape is defined on this side.
     */
    fun compactedTopicSpec(name: String, partitions: Int, replicationFactor: Short = 1): NewTopic =
        NewTopic(name, partitions, replicationFactor).configs(
            mapOf(KafkaTopicConfig.CLEANUP_POLICY_CONFIG to "compact")
        )
}
