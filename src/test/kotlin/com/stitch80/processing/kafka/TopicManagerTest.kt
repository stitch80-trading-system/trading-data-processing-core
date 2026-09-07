package com.stitch80.processing.kafka

import org.apache.kafka.common.config.TopicConfig
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Test

class TopicManagerTest {

    @Test
    fun `creates a compacted topic with cleanup policy compact and no retention`() {
        // A config topic under cleanup.policy=delete loses instruments after the retention
        // window: the engine restarts and its global store is missing every symbol whose
        // last update aged out. The policy is correctness, not tuning.
        val spec = TopicManager.compactedTopicSpec("config.instruments", partitions = 1)
        assertEquals("compact", spec.configs()[TopicConfig.CLEANUP_POLICY_CONFIG])
        assertNull(spec.configs()[TopicConfig.RETENTION_MS_CONFIG])
        assertEquals(1, spec.numPartitions())
    }
}
