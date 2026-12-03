package kafka

import kafka.broker.KafkaServer
import kafka.broker.RequestRouter
import kafka.config.BrokerConfig
import kafka.metadata.ClusterMetadataRepository
import kafka.protocol.ApiKey
import kafka.protocol.ErrorCode
import kafka.protocol.KafkaReader
import kafka.protocol.KafkaWriter
import kafka.storage.PartitionLogStore
import org.junit.jupiter.api.Assertions.assertArrayEquals
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.io.DataInputStream
import java.net.Socket
import java.nio.file.Files
import java.nio.file.Path
import java.util.UUID
import java.util.concurrent.Callable
import java.util.concurrent.Executors

class BrokerApisAndServerTest {

    private fun newRouter(logDir: Path): RequestRouter =
        RequestRouter(ClusterMetadataRepository(logDir), PartitionLogStore(logDir))

    @Test
    fun `Task 4 - ApiVersions v4 advertises Produce 0_11 alongside Fetch, ApiVersions, and DescribeTopicPartitions`(@TempDir tempDir: Path) {
        val router = newRouter(tempDir)

        val validReq = TestLogFixtures.buildRequestPayload(
            apiKey = ApiKey.API_VERSIONS.code,
            apiVersion = 4,
            correlationId = 0x67890abc,
        ) {
            writeCompactString("kafka-cli")
            writeCompactString("0.1")
            writeEmptyTagBuffer()
        }

        val validResp = router.route(validReq)
        val reader = assertFramedResponse(validResp)
        assertEquals(0x67890abc, reader.readInt32()) // Response Header v0 (no TAG_BUFFER)
        assertEquals(ErrorCode.NONE.code, reader.readInt16())

        val apis = reader.readCompactArray { elem ->
            val key = elem.readInt16()
            val min = elem.readInt16()
            val max = elem.readInt16()
            elem.skipTagBuffer()
            Triple(key, min, max)
        }.associate { it.first to (it.second to it.third) }

        assertEquals(0.toShort() to 11.toShort(), apis[ApiKey.PRODUCE.code])
        assertEquals(0.toShort() to 16.toShort(), apis[ApiKey.FETCH.code])
        assertEquals(0.toShort() to 4.toShort(), apis[ApiKey.API_VERSIONS.code])
        assertEquals(0.toShort() to 0.toShort(), apis[ApiKey.DESCRIBE_TOPIC_PARTITIONS.code])
        assertEquals(0, reader.readInt32()) // throttle_time_ms
        reader.skipTagBuffer()
        assertEquals(0, reader.remaining)

        // Unsupported version
        val invalidVersionReq = TestLogFixtures.buildRequestPayload(
            apiKey = ApiKey.API_VERSIONS.code,
            apiVersion = 99,
            correlationId = 42,
        ) {}
        val invalidResp = assertFramedResponse(router.route(invalidVersionReq))
        assertEquals(42, invalidResp.readInt32())
        assertEquals(ErrorCode.UNSUPPORTED_VERSION.code, invalidResp.readInt16())
    }

    @Test
    fun `DescribeTopicPartitions v0 sorts multiple topics and handles known and unknown topics`(@TempDir tempDir: Path) {
        val appleId = UUID.fromString("10101010-2020-3030-4040-505050505050")
        TestLogFixtures.writeClusterMetadataLog(
            logDir = tempDir,
            topics = listOf(
                TestLogFixtures.TopicSpec(name = "apple", topicId = appleId, partitionIndices = listOf(0, 1)),
            ),
        )
        val router = newRouter(tempDir)

        val req = TestLogFixtures.buildRequestPayload(
            apiKey = ApiKey.DESCRIBE_TOPIC_PARTITIONS.code,
            apiVersion = 0,
            correlationId = 777,
        ) {
            writeCompactArray(listOf("zebra", "apple")) { topicName ->
                writeCompactString(topicName)
                writeEmptyTagBuffer()
            }
            writeInt32(100) // response_partition_limit
            writeInt8(-1) // null cursor
            writeEmptyTagBuffer()
        }

        val reader = assertFramedResponse(router.route(req))
        assertEquals(777, reader.readInt32())
        reader.skipTagBuffer() // Response Header v1
        assertEquals(0, reader.readInt32()) // throttle_time_ms

        val topics = reader.readCompactArray { topicReader ->
            val err = topicReader.readInt16()
            val name = topicReader.readCompactString()
            val id = topicReader.readUuid()
            val isInternal = topicReader.readBoolean()
            val partIndices = topicReader.readCompactArray { partReader ->
                assertEquals(ErrorCode.NONE.code, partReader.readInt16())
                val idx = partReader.readInt32()
                partReader.readInt32() // leader_id
                partReader.readInt32() // leader_epoch
                partReader.readCompactArray { it.readInt32() } // replicas
                partReader.readCompactArray { it.readInt32() } // isr
                partReader.readCompactArray { it.readInt32() } // elr
                partReader.readCompactArray { it.readInt32() } // last_known_elr
                partReader.readCompactArray { it.readInt32() } // offline_replicas
                partReader.skipTagBuffer()
                idx
            }
            topicReader.readInt32() // authorized_ops
            topicReader.skipTagBuffer()
            assertEquals(false, isInternal)
            Triple(name, err, id to partIndices)
        }

        assertEquals(2, topics.size)
        assertEquals("apple", topics[0].first)
        assertEquals(ErrorCode.NONE.code, topics[0].second)
        assertEquals(appleId to listOf(0, 1), topics[0].third)

        assertEquals("zebra", topics[1].first)
        assertEquals(ErrorCode.UNKNOWN_TOPIC_OR_PARTITION.code, topics[1].second)
        assertEquals(UUID(0L, 0L) to emptyList<Int>(), topics[1].third)

        assertEquals((-1).toByte(), reader.readInt8()) // next_cursor
        reader.skipTagBuffer()
        assertEquals(0, reader.remaining)
    }

    @Test
    fun `Fetch v16 with no topics returns empty responses array`(@TempDir tempDir: Path) {
        val router = newRouter(tempDir)
        val req = TestLogFixtures.buildFetchV16Payload(correlationId = 101, topics = emptyList())

        val reader = assertFramedResponse(router.route(req))
        assertEquals(101, reader.readInt32())
        reader.skipTagBuffer() // Response Header v1
        assertEquals(0, reader.readInt32()) // throttle_time_ms
        assertEquals(ErrorCode.NONE.code, reader.readInt16()) // top-level error_code
        assertEquals(0, reader.readInt32()) // session_id
        val responses = reader.readCompactArray { it }
        assertTrue(responses.isEmpty())
        reader.skipTagBuffer()
        assertEquals(0, reader.remaining)
    }

    @Test
    fun `Fetch v16 with unknown topic returns UNKNOWN_TOPIC_ID 100`(@TempDir tempDir: Path) {
        val router = newRouter(tempDir)
        val unknownTopicId = UUID.randomUUID()
        val req = TestLogFixtures.buildFetchV16Payload(
            correlationId = 202,
            topics = listOf(unknownTopicId to listOf(0)),
        )

        val reader = assertFramedResponse(router.route(req))
        assertEquals(202, reader.readInt32())
        reader.skipTagBuffer()
        assertEquals(0, reader.readInt32()) // throttle_time_ms
        assertEquals(ErrorCode.NONE.code, reader.readInt16()) // top-level error_code
        assertEquals(0, reader.readInt32()) // session_id

        val topicResponses = reader.readCompactArray { topicReader ->
            val topicId = topicReader.readUuid()
            val partitions = topicReader.readCompactArray { partReader ->
                val partitionIndex = partReader.readInt32()
                val errorCode = partReader.readInt16()
                partReader.readInt64() // high_watermark
                partReader.readInt64() // last_stable_offset
                partReader.readInt64() // log_start_offset
                partReader.readCompactArray { it } // aborted_transactions
                partReader.readInt32() // preferred_read_replica
                val records = partReader.readCompactNullableBytes()
                partReader.skipTagBuffer()
                Triple(partitionIndex, errorCode, records)
            }
            topicReader.skipTagBuffer()
            topicId to partitions
        }

        assertEquals(1, topicResponses.size)
        assertEquals(unknownTopicId, topicResponses[0].first)
        assertEquals(1, topicResponses[0].second.size)
        val (partIdx, errCode, records) = topicResponses[0].second[0]
        assertEquals(0, partIdx)
        assertEquals(ErrorCode.UNKNOWN_TOPIC_ID.code, errCode)
        assertNull(records)

        reader.skipTagBuffer()
        assertEquals(0, reader.remaining)
    }

    @Test
    fun `Task 1 - Fetch v16 with existing empty topic returns error_code 0 and 0 records`(@TempDir tempDir: Path) {
        val emptyTopicId = UUID.fromString("aaaa0000-bbbb-1111-cccc-222222222222")
        TestLogFixtures.writeClusterMetadataLog(
            logDir = tempDir,
            topics = listOf(
                TestLogFixtures.TopicSpec(
                    name = "empty-topic",
                    topicId = emptyTopicId,
                    partitionIndices = listOf(0),
                ),
            ),
        )
        TestLogFixtures.writeEmptyTopicLog(tempDir, "empty-topic", partitionIndex = 0)

        val router = newRouter(tempDir)
        val req = TestLogFixtures.buildFetchV16Payload(
            correlationId = 303,
            topics = listOf(emptyTopicId to listOf(0)),
        )

        val reader = assertFramedResponse(router.route(req))
        assertEquals(303, reader.readInt32())
        reader.skipTagBuffer() // Response Header v1
        assertEquals(0, reader.readInt32()) // throttle_time_ms
        assertEquals(ErrorCode.NONE.code, reader.readInt16()) // top-level error_code
        assertEquals(0, reader.readInt32()) // session_id

        val topicResponses = reader.readCompactArray { topicReader ->
            val topicId = topicReader.readUuid()
            val partitions = topicReader.readCompactArray { partReader ->
                val partitionIndex = partReader.readInt32()
                val errorCode = partReader.readInt16()
                val highWatermark = partReader.readInt64()
                val lastStableOffset = partReader.readInt64()
                val logStartOffset = partReader.readInt64()
                val abortedTxns = partReader.readCompactArray { it }
                val preferredReplica = partReader.readInt32()
                val recordsBytes = partReader.readCompactNullableBytes()
                partReader.skipTagBuffer()
                assertEquals(0L, highWatermark)
                assertEquals(0L, lastStableOffset)
                assertEquals(0L, logStartOffset)
                assertTrue(abortedTxns.isEmpty())
                assertEquals(-1, preferredReplica)
                Triple(partitionIndex, errorCode, recordsBytes)
            }
            topicReader.skipTagBuffer()
            topicId to partitions
        }

        assertEquals(1, topicResponses.size)
        assertEquals(emptyTopicId, topicResponses[0].first)
        assertEquals(1, topicResponses[0].second.size)

        val (partitionIndex, partitionErrorCode, recordsBytes) = topicResponses[0].second[0]
        assertEquals(0, partitionIndex)
        assertEquals(ErrorCode.NONE.code, partitionErrorCode)
        assertEquals(0, recordsBytes?.size ?: 0) // 0 RecordBatch bytes -> 0 records

        reader.skipTagBuffer()
        assertEquals(0, reader.remaining) // exact message_size, zero extra bytes
    }

    @Test
    fun `Task 2 - Fetch v16 with single message on disk returns exact RecordBatch bytes`(@TempDir tempDir: Path) {
        val singleMsgTopicId = UUID.fromString("12345678-9abc-def0-1234-56789abcdef0")
        TestLogFixtures.writeClusterMetadataLog(
            logDir = tempDir,
            topics = listOf(
                TestLogFixtures.TopicSpec(
                    name = "greetings",
                    topicId = singleMsgTopicId,
                    partitionIndices = listOf(0),
                ),
            ),
        )
        val expectedBatchBytes = TestLogFixtures.writeSingleMessageTopicLog(
            logDir = tempDir,
            topicName = "greetings",
            partitionIndex = 0,
            messageValue = "Hello CodeCrafters!",
        )

        val router = newRouter(tempDir)
        val req = TestLogFixtures.buildFetchV16Payload(
            correlationId = 404,
            topics = listOf(singleMsgTopicId to listOf(0)),
        )

        val reader = assertFramedResponse(router.route(req))
        assertEquals(404, reader.readInt32())
        reader.skipTagBuffer() // Response Header v1
        assertEquals(0, reader.readInt32()) // throttle_time_ms
        assertEquals(ErrorCode.NONE.code, reader.readInt16()) // top-level error_code
        assertEquals(0, reader.readInt32()) // session_id

        val topicResponses = reader.readCompactArray { topicReader ->
            val topicId = topicReader.readUuid()
            val partitions = topicReader.readCompactArray { partReader ->
                val partitionIndex = partReader.readInt32()
                val errorCode = partReader.readInt16()
                partReader.readInt64() // high_watermark
                partReader.readInt64() // last_stable_offset
                partReader.readInt64() // log_start_offset
                val abortedTxns = partReader.readCompactArray { it }
                partReader.readInt32() // preferred_read_replica
                val recordsBytes = partReader.readCompactNullableBytes()
                partReader.skipTagBuffer()
                assertTrue(abortedTxns.isEmpty())
                Triple(partitionIndex, errorCode, recordsBytes)
            }
            topicReader.skipTagBuffer()
            topicId to partitions
        }

        assertEquals(1, topicResponses.size)
        assertEquals(singleMsgTopicId, topicResponses[0].first)
        assertEquals(1, topicResponses[0].second.size)

        val (partitionIndex, partitionErrorCode, recordsBytes) = topicResponses[0].second[0]
        assertEquals(0, partitionIndex)
        assertEquals(ErrorCode.NONE.code, partitionErrorCode)
        assertNotNull(recordsBytes)
        assertArrayEquals(expectedBatchBytes, recordsBytes)

        val batchReader = KafkaReader(recordsBytes ?: ByteArray(0))
        assertEquals(0L, batchReader.readInt64()) // base_offset
        val batchLen = batchReader.readInt32()
        assertEquals(batchReader.remaining, batchLen)

        reader.skipTagBuffer()
        assertEquals(0, reader.remaining) // exact message_size, zero extra bytes
    }

    @Test
    fun `Task 3 - Fetch v16 with multiple messages on disk returns all RecordBatches for requested partition`(@TempDir tempDir: Path) {
        val multiMsgTopicId = UUID.fromString("99999999-8888-7777-6666-555555555555")
        val targetPartition = 1
        TestLogFixtures.writeClusterMetadataLog(
            logDir = tempDir,
            topics = listOf(
                TestLogFixtures.TopicSpec(
                    name = "multi-events",
                    topicId = multiMsgTopicId,
                    partitionIndices = listOf(0, targetPartition),
                ),
            ),
        )
        val expectedBatches = TestLogFixtures.writeMultipleMessagesTopicLog(
            logDir = tempDir,
            topicName = "multi-events",
            partitionIndex = targetPartition,
            messages = listOf(
                null to "msg-one",
                null to "msg-two",
                null to "msg-three",
            ),
        )
        val expectedConcatenated = KafkaWriter().apply {
            expectedBatches.forEach { writeRawBytes(it) }
        }.toByteArray()

        val router = newRouter(tempDir)
        val req = TestLogFixtures.buildFetchV16Payload(
            correlationId = 505,
            topics = listOf(multiMsgTopicId to listOf(targetPartition)),
        )

        val reader = assertFramedResponse(router.route(req))
        assertEquals(505, reader.readInt32())
        reader.skipTagBuffer() // Response Header v1
        assertEquals(0, reader.readInt32()) // throttle_time_ms
        assertEquals(ErrorCode.NONE.code, reader.readInt16()) // top-level error_code
        assertEquals(0, reader.readInt32()) // session_id

        val topicResponses = reader.readCompactArray { topicReader ->
            val topicId = topicReader.readUuid()
            val partitions = topicReader.readCompactArray { partReader ->
                val partitionIndex = partReader.readInt32()
                val errorCode = partReader.readInt16()
                partReader.readInt64() // high_watermark
                partReader.readInt64() // last_stable_offset
                partReader.readInt64() // log_start_offset
                val abortedTxns = partReader.readCompactArray { it }
                partReader.readInt32() // preferred_read_replica
                val recordsBytes = partReader.readCompactNullableBytes()
                partReader.skipTagBuffer()
                assertTrue(abortedTxns.isEmpty())
                Triple(partitionIndex, errorCode, recordsBytes)
            }
            topicReader.skipTagBuffer()
            topicId to partitions
        }

        assertEquals(1, topicResponses.size)
        assertEquals(multiMsgTopicId, topicResponses[0].first)
        assertEquals(1, topicResponses[0].second.size)

        val (partitionIndex, partitionErrorCode, recordsBytes) = topicResponses[0].second[0]
        assertEquals(targetPartition, partitionIndex)
        assertEquals(ErrorCode.NONE.code, partitionErrorCode)
        assertNotNull(recordsBytes)
        assertArrayEquals(expectedConcatenated, recordsBytes)

        val batchesReader = KafkaReader(recordsBytes ?: ByteArray(0))
        val decodedBaseOffsets = mutableListOf<Long>()
        while (batchesReader.remaining > 0) {
            decodedBaseOffsets += batchesReader.readInt64()
            val batchLength = batchesReader.readInt32()
            batchesReader.skipBytes(batchLength, "RecordBatchBody")
        }
        assertEquals(listOf(0L, 1L, 2L), decodedBaseOffsets)

        reader.skipTagBuffer()
        assertEquals(0, reader.remaining)
    }

    @Test
    fun `Task 5 - Produce v11 responds with UNKNOWN_TOPIC_OR_PARTITION 3 for invalid topic or invalid partition`(@TempDir tempDir: Path) {
        val knownTopicId = UUID.fromString("abcd1234-0000-1111-2222-333344445555")
        TestLogFixtures.writeClusterMetadataLog(
            logDir = tempDir,
            topics = listOf(
                TestLogFixtures.TopicSpec(name = "known-topic", topicId = knownTopicId, partitionIndices = listOf(0)),
            ),
        )
        val router = newRouter(tempDir)
        val sampleBatch = TestLogFixtures.encodeMessageBatch(baseOffset = 0L, records = listOf(null to "hello"))

        // Case 1: valid topic, invalid partition (99)
        val invalidPartitionReq = TestLogFixtures.buildProduceV11Payload(
            correlationId = 601,
            topics = listOf("known-topic" to listOf(99 to sampleBatch)),
        )
        assertSinglePartitionProduceResponse(
            framedResponse = router.route(invalidPartitionReq),
            expectedCorrelationId = 601,
            expectedTopicName = "known-topic",
            expectedPartitionIndex = 99,
            expectedErrorCode = ErrorCode.UNKNOWN_TOPIC_OR_PARTITION,
            expectedBaseOffset = -1L,
            expectedLogAppendTimeMs = -1L,
            expectedLogStartOffset = -1L,
        )
        assertFalse(Files.exists(tempDir.resolve("known-topic-99")), "Invalid partition must not create directories on disk")

        // Case 2: invalid topic, partition 0 (with non-null transactionalId to test full ProduceRequest parsing)
        val invalidTopicReq = TestLogFixtures.buildProduceV11Payload(
            correlationId = 602,
            transactionalId = "txn-1",
            topics = listOf("missing-topic" to listOf(0 to sampleBatch)),
        )
        assertSinglePartitionProduceResponse(
            framedResponse = router.route(invalidTopicReq),
            expectedCorrelationId = 602,
            expectedTopicName = "missing-topic",
            expectedPartitionIndex = 0,
            expectedErrorCode = ErrorCode.UNKNOWN_TOPIC_OR_PARTITION,
            expectedBaseOffset = -1L,
            expectedLogAppendTimeMs = -1L,
            expectedLogStartOffset = -1L,
        )
        assertFalse(Files.exists(tempDir.resolve("missing-topic-0")), "Invalid topic must not create directories on disk")
    }

    @Test
    fun `Task 6 - Produce v11 responds with NO_ERROR 0 and base_offset 0 for valid topic and partition`(@TempDir tempDir: Path) {
        val validTopicId = UUID.fromString("feedface-cafe-babe-1234-567890abcdef")
        TestLogFixtures.writeClusterMetadataLog(
            logDir = tempDir,
            topics = listOf(
                TestLogFixtures.TopicSpec(
                    name = "valid-topic",
                    topicId = validTopicId,
                    partitionIndices = listOf(0, 2),
                ),
            ),
        )
        val router = newRouter(tempDir)
        val sampleBatch = TestLogFixtures.encodeMessageBatch(baseOffset = 0L, records = listOf(null to "event-payload"))

        val validReq = TestLogFixtures.buildProduceV11Payload(
            correlationId = 650,
            topics = listOf("valid-topic" to listOf(2 to sampleBatch)),
        )
        assertSinglePartitionProduceResponse(
            framedResponse = router.route(validReq),
            expectedCorrelationId = 650,
            expectedTopicName = "valid-topic",
            expectedPartitionIndex = 2,
            expectedErrorCode = ErrorCode.NONE,
            expectedBaseOffset = 0L,
            expectedLogAppendTimeMs = -1L,
            expectedLogStartOffset = 0L,
        )

        val missingMiddlePartitionReq = TestLogFixtures.buildProduceV11Payload(
            correlationId = 651,
            topics = listOf("valid-topic" to listOf(1 to sampleBatch)),
        )
        assertSinglePartitionProduceResponse(
            framedResponse = router.route(missingMiddlePartitionReq),
            expectedCorrelationId = 651,
            expectedTopicName = "valid-topic",
            expectedPartitionIndex = 1,
            expectedErrorCode = ErrorCode.UNKNOWN_TOPIC_OR_PARTITION,
            expectedBaseOffset = -1L,
            expectedLogAppendTimeMs = -1L,
            expectedLogStartOffset = -1L,
        )
    }

    @Test
    fun `Task 7 - Produce v11 persists single record to disk and round-trips via Fetch v16`(@TempDir tempDir: Path) {
        val topicId = UUID.fromString("77777777-6666-5555-4444-333333333333")
        TestLogFixtures.writeClusterMetadataLog(
            logDir = tempDir,
            topics = listOf(
                TestLogFixtures.TopicSpec(
                    name = "persisted-topic",
                    topicId = topicId,
                    partitionIndices = listOf(0),
                ),
            ),
        )

        val router = newRouter(tempDir)
        val recordBatchBytes = TestLogFixtures.encodeMessageBatch(
            baseOffset = 0L,
            records = listOf(null to "single-persisted-message"),
        )

        val produceReq = TestLogFixtures.buildProduceV11Payload(
            correlationId = 670,
            topics = listOf("persisted-topic" to listOf(0 to recordBatchBytes)),
        )

        assertSinglePartitionProduceResponse(
            framedResponse = router.route(produceReq),
            expectedCorrelationId = 670,
            expectedTopicName = "persisted-topic",
            expectedPartitionIndex = 0,
            expectedErrorCode = ErrorCode.NONE,
            expectedBaseOffset = 0L,
            expectedLogAppendTimeMs = -1L,
            expectedLogStartOffset = 0L,
        )

        // Verify exact on-disk file at <log-dir>/<topic-name>-<partition-index>/00000000000000000000.log
        val expectedLogFile = tempDir.resolve("persisted-topic-0/00000000000000000000.log")
        assertTrue(Files.isRegularFile(expectedLogFile), "Expected segment log file to be created on disk")
        assertArrayEquals(recordBatchBytes, Files.readAllBytes(expectedLogFile))

        // Verify full round-trip: Fetch v16 reads back the produced RecordBatch byte-for-byte
        val fetchReq = TestLogFixtures.buildFetchV16Payload(
            correlationId = 671,
            topics = listOf(topicId to listOf(0)),
        )
        val fetchReader = assertFramedResponse(router.route(fetchReq))
        assertEquals(671, fetchReader.readInt32())
        fetchReader.skipTagBuffer()
        assertEquals(0, fetchReader.readInt32()) // throttle_time_ms
        assertEquals(ErrorCode.NONE.code, fetchReader.readInt16())
        assertEquals(0, fetchReader.readInt32()) // session_id

        val fetchedTopics = fetchReader.readCompactArray { tr ->
            val id = tr.readUuid()
            val parts = tr.readCompactArray { pr ->
                assertEquals(0, pr.readInt32())
                assertEquals(ErrorCode.NONE.code, pr.readInt16())
                pr.readInt64()
                pr.readInt64()
                pr.readInt64()
                pr.readCompactArray { it }
                pr.readInt32()
                val bytes = pr.readCompactNullableBytes()
                pr.skipTagBuffer()
                bytes
            }
            tr.skipTagBuffer()
            id to parts
        }
        assertArrayEquals(recordBatchBytes, fetchedTopics.single().second.single())
    }

    @Test
    fun `KafkaServer handles serial, concurrent, and malformed client connections over TCP`(@TempDir tempDir: Path) {
        val topicId = UUID.randomUUID()
        TestLogFixtures.writeClusterMetadataLog(
            logDir = tempDir,
            topics = listOf(TestLogFixtures.TopicSpec("events", topicId, listOf(0, 1))),
        )
        val expectedBatches = TestLogFixtures.writeMultipleMessagesTopicLog(
            logDir = tempDir,
            topicName = "events",
            partitionIndex = 0,
            messages = listOf(null to "tcp-event-1", null to "tcp-event-2"),
        )
        val expectedBytes = KafkaWriter().apply { expectedBatches.forEach { writeRawBytes(it) } }.toByteArray()

        val config = BrokerConfig(port = 0, logDir = tempDir)
        val router = newRouter(tempDir)

        KafkaServer(config, router).use { server ->
            val serverThread = Thread.ofVirtual().start { server.acceptLoop() }
            val port = server.boundPort

            // 1. Malformed client (invalid negative message_size) should not crash server
            Socket("127.0.0.1", port).use { badSocket ->
                badSocket.getOutputStream().write(byteArrayOf(0xFF.toByte(), 0xFF.toByte(), 0xFF.toByte(), 0xFF.toByte()))
                badSocket.getOutputStream().flush()
            }

            // 2. Sequential Produce (v11) requests over TCP on partition 1 + invalid requests
            val producedBatch = TestLogFixtures.encodeMessageBatch(0L, listOf(null to "tcp-produced-payload"))
            Socket("127.0.0.1", port).use { produceSocket ->
                val out = produceSocket.getOutputStream()
                val input = DataInputStream(produceSocket.getInputStream())

                val validReq = TestLogFixtures.buildProduceV11Payload(
                    correlationId = 700,
                    topics = listOf("events" to listOf(1 to producedBatch)),
                )
                out.write(TestLogFixtures.framePayload(validReq))
                out.flush()
                val validRespBytes = ByteArray(input.readInt()).also { input.readFully(it) }
                assertSinglePartitionProduceResponse(
                    framedResponse = TestLogFixtures.framePayload(validRespBytes),
                    expectedCorrelationId = 700,
                    expectedTopicName = "events",
                    expectedPartitionIndex = 1,
                    expectedErrorCode = ErrorCode.NONE,
                    expectedBaseOffset = 0L,
                    expectedLogAppendTimeMs = -1L,
                    expectedLogStartOffset = 0L,
                )
                assertArrayEquals(
                    producedBatch,
                    Files.readAllBytes(tempDir.resolve("events-1/00000000000000000000.log")),
                )

                listOf("events" to 99, "unknown-topic" to 0).forEachIndexed { idx, (topic, part) ->
                    val corrId = 701 + idx
                    val req = TestLogFixtures.buildProduceV11Payload(
                        correlationId = corrId,
                        topics = listOf(topic to listOf(part to producedBatch)),
                    )
                    out.write(TestLogFixtures.framePayload(req))
                    out.flush()

                    val respSize = input.readInt()
                    val respBytes = ByteArray(respSize)
                    input.readFully(respBytes)
                    assertSinglePartitionProduceResponse(
                        framedResponse = TestLogFixtures.framePayload(respBytes),
                        expectedCorrelationId = corrId,
                        expectedTopicName = topic,
                        expectedPartitionIndex = part,
                        expectedErrorCode = ErrorCode.UNKNOWN_TOPIC_OR_PARTITION,
                        expectedBaseOffset = -1L,
                        expectedLogAppendTimeMs = -1L,
                        expectedLogStartOffset = -1L,
                    )
                }
            }

            // 3. Concurrent clients sending multiple sequential Fetch (v16) requests reading partition 0 from disk
            Executors.newVirtualThreadPerTaskExecutor().use { pool ->
                val tasks = (1..4).map { clientIdx ->
                    Callable {
                        Socket("127.0.0.1", port).use { socket ->
                            val out = socket.getOutputStream()
                            val input = DataInputStream(socket.getInputStream())
                            repeat(3) { seq ->
                                val corrId = clientIdx * 100 + seq
                                val payload = TestLogFixtures.buildFetchV16Payload(
                                    correlationId = corrId,
                                    topics = listOf(topicId to listOf(0)),
                                )
                                out.write(TestLogFixtures.framePayload(payload))
                                out.flush()

                                val respSize = input.readInt()
                                val respBody = ByteArray(respSize)
                                input.readFully(respBody)

                                val reader = KafkaReader(respBody)
                                assertEquals(corrId, reader.readInt32())
                                reader.skipTagBuffer()
                                assertEquals(0, reader.readInt32()) // throttle_time_ms
                                assertEquals(ErrorCode.NONE.code, reader.readInt16())
                                assertEquals(0, reader.readInt32()) // session_id
                                val topics = reader.readCompactArray { tr ->
                                    tr.readUuid()
                                    val parts = tr.readCompactArray { pr ->
                                        pr.readInt32()
                                        pr.readInt16()
                                        pr.readInt64()
                                        pr.readInt64()
                                        pr.readInt64()
                                        pr.readCompactArray { it }
                                        pr.readInt32()
                                        val bytes = pr.readCompactNullableBytes()
                                        pr.skipTagBuffer()
                                        bytes
                                    }
                                    tr.skipTagBuffer()
                                    parts
                                }
                                assertArrayEquals(expectedBytes, topics[0][0])
                            }
                        }
                    }
                }
                pool.invokeAll(tasks).forEach { it.get() }
            }

            server.close()
            serverThread.join(2_000)
        }
    }

    private fun assertSinglePartitionProduceResponse(
        framedResponse: ByteArray,
        expectedCorrelationId: Int,
        expectedTopicName: String,
        expectedPartitionIndex: Int,
        expectedErrorCode: ErrorCode,
        expectedBaseOffset: Long,
        expectedLogAppendTimeMs: Long,
        expectedLogStartOffset: Long,
    ) {
        val reader = assertFramedResponse(framedResponse)
        assertEquals(expectedCorrelationId, reader.readInt32())
        reader.skipTagBuffer() // Response Header v1

        val topics = reader.readCompactArray { topicReader ->
            val name = topicReader.readCompactString()
            val partitions = topicReader.readCompactArray { partReader ->
                val index = partReader.readInt32()
                val errorCode = partReader.readInt16()
                val baseOffset = partReader.readInt64()
                val logAppendTimeMs = partReader.readInt64()
                val logStartOffset = partReader.readInt64()
                val recordErrors = partReader.readCompactArray { errReader ->
                    val batchIdx = errReader.readInt32()
                    val msg = errReader.readCompactNullableString()
                    errReader.skipTagBuffer()
                    batchIdx to msg
                }
                val errorMessage = partReader.readCompactNullableString()
                partReader.skipTagBuffer()

                assertEquals(expectedPartitionIndex, index)
                assertEquals(expectedErrorCode.code, errorCode)
                assertEquals(expectedBaseOffset, baseOffset)
                assertEquals(expectedLogAppendTimeMs, logAppendTimeMs)
                assertEquals(expectedLogStartOffset, logStartOffset)
                assertTrue(recordErrors.isEmpty())
                assertNull(errorMessage)
                index
            }
            topicReader.skipTagBuffer()
            name to partitions
        }

        assertEquals(1, topics.size)
        assertEquals(expectedTopicName, topics[0].first)
        assertEquals(listOf(expectedPartitionIndex), topics[0].second)

        assertEquals(0, reader.readInt32()) // throttle_time_ms
        reader.skipTagBuffer()
        assertEquals(0, reader.remaining) // exact message_size, zero extra bytes
    }

    private fun assertFramedResponse(framedBytes: ByteArray): KafkaReader {
        val outer = KafkaReader(framedBytes)
        val declaredSize = outer.readInt32()
        assertEquals(outer.remaining, declaredSize, "message_size must match exact header + body byte count")
        return outer.slice(declaredSize, "ResponseFrame")
    }
}
