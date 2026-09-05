package com.stitch80.processing.kafka

import mu.KotlinLogging
import org.apache.kafka.clients.admin.AdminClient
import org.apache.kafka.clients.admin.AdminClientConfig
import java.util.Properties
import java.util.regex.Pattern

private val logger = KotlinLogging.logger {}

/**
 * Guards the co-partitioning invariant the HTF veto depends on.
 *
 * IndicatorProcessor keeps per-(symbol:interval) state in a task-local store and reads
 * higher-timeframe state for the SAME symbol from that store. Kafka Streams assigns
 * partition N of every pattern-matched topic to task N, and the producers key records
 * by symbol — so a symbol's lower- and higher-TF records meet in one task only when all
 * of that symbol's kline topics have the SAME partition count. Kafka does not enforce
 * this for pattern subscriptions; a drifted topic (e.g. broker-auto-created with 1
 * partition) silently disables the veto, because the missing HTF state just passes
 * signals through.
 *
 * Topics are grouped by name minus the trailing ".<interval>" segment
 * (raw.binance.klines.btcusdt.4h → group raw.binance.klines.btcusdt); partition counts
 * must be equal within a group. Counts may differ across groups (other symbols or
 * exchanges) — those never share state.
 *
 * Limitation: this runs at startup, so topics created later (regex subscription picks
 * them up within metadata.max.age.ms) are not re-checked. The htf-veto missing-state
 * metric in IndicatorProcessor covers runtime detection.
 */
object CopartitionValidator {

    /**
     * Converts config wildcard patterns (e.g. "raw.binance.klines.*") to a regex.
     * Used for BOTH the Streams source subscription (Main.buildTopology) and this
     * check, so the validated topic set is exactly the consumed topic set.
     */
    fun topicPattern(patterns: List<String>): Pattern =
        Pattern.compile(patterns.joinToString("|") { it.replace(".", "\\.").replace("*", ".*") })

    /** Returns one human-readable violation per symbol group with unequal partition counts. */
    fun findViolations(topicPartitions: Map<String, Int>, patterns: List<String>): List<String> {
        val pattern = topicPattern(patterns)

        return topicPartitions.keys
            .filter { pattern.matcher(it).matches() }
            .groupBy { it.substringBeforeLast('.') }
            .filterValues { topics -> topics.map(topicPartitions::getValue).distinct().size > 1 }
            .map { (group, topics) ->
                val detail = topics.sorted().joinToString(", ") { "$it=${topicPartitions.getValue(it)}" }
                "Symbol group '$group' has unequal partition counts: $detail"
            }
            .sorted()
    }

    /**
     * Fails fast (IllegalStateException) if any existing kline topic group violates
     * co-partitioning. Topics that don't exist yet are fine — producers create them
     * with uniform counts before producing.
     */
    fun ensureCopartitioned(bootstrapServers: String, patterns: List<String>) {
        val props = Properties().apply {
            put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers)
        }

        AdminClient.create(props).use { admin ->
            val pattern = topicPattern(patterns)
            val matched = admin.listTopics().names().get().filter { pattern.matcher(it).matches() }

            if (matched.isEmpty()) {
                logger.info { "Co-partitioning check: no topics matching $patterns exist yet, nothing to validate" }
                return
            }

            val counts = admin.describeTopics(matched).allTopicNames().get()
                .mapValues { (_, description) -> description.partitions().size }

            val violations = findViolations(counts, patterns)
            check(violations.isEmpty()) {
                "Co-partitioning check failed — the HTF veto would silently stop working " +
                        "for the affected symbols:\n" + violations.joinToString("\n") +
                        "\nAlign the partition counts of each symbol's kline topics " +
                        "(or set COPARTITION_CHECK=false to bypass at your own risk)."
            }

            logger.info { "Co-partitioning check passed for ${matched.size} kline topic(s)" }
        }
    }
}
