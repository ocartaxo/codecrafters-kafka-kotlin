package kafka

import kafka.protocol.ApiKey
import kafka.protocol.KafkaWriter
import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.nio.file.Files
import java.nio.file.Path
import java.util.UUID
import java.util.zip.CRC32C

object TestLogFixtures {
    data class TopicSpec(
        val name: String,
        val topicId: UUID,
        val partitionIndices: List<Int>,
        val leaderId: Int = 1,
        val leaderEpoch: Int = 0,
    )

    fun writeClusterMetadataLog(logDir: Path, topics: List<TopicSpec>): Path {
        val metadataDir = logDir.resolve("__cluster_metadata-0")
        Files.createDirectories(metadataDir)
        val logFile = metadataDir.resolve("00000000000000000000.log")

        val recordsPayload = mutableListOf<ByteArray>()
        var offsetDelta = 0
        for (topic in topics) {
            recordsPayload += encodeRecord(
                offsetDelta = offsetDelta++,
                value = encodeTopicRecordValue(topic.name, topic.topicId),
            )
            for (partitionIndex in topic.partitionIndices) {
                recordsPayload += encodeRecord(
                    offsetDelta = offsetDelta++,
                    value = encodePartitionRecordValue(
                        partitionIndex = partitionIndex,
                        topicId = topic.topicId,
                        leaderId = topic.leaderId,
                        leaderEpoch = topic.leaderEpoch,
                    ),
                )
            }
        }

        val batchBytes = encodeRecordBatch(baseOffset = 0L, records = recordsPayload)
        Files.write(logFile, batchBytes)
        return logFile
    }

    fun writeEmptyTopicLog(logDir: Path, topicName: String, partitionIndex: Int = 0): Path {
        val partitionDir = logDir.resolve("$topicName-$partitionIndex")
        Files.createDirectories(partitionDir)
        val logFile = partitionDir.resolve("00000000000000000000.log")
        Files.write(logFile, ByteArray(0))
        return logFile
    }

    fun writeSingleMessageTopicLog(
        logDir: Path,
        topicName: String,
        partitionIndex: Int = 0,
        messageValue: String = "Hello World!",
        key: String? = null,
    ): ByteArray =
        writeMultipleMessagesTopicLog(
            logDir = logDir,
            topicName = topicName,
            partitionIndex = partitionIndex,
            messages = listOf(key to messageValue),
        ).single()

    fun writeMultipleMessagesTopicLog(
        logDir: Path,
        topicName: String,
        partitionIndex: Int = 0,
        messages: List<Pair<String?, String>>,
    ): List<ByteArray> {
        val partitionDir = logDir.resolve("$topicName-$partitionIndex")
        Files.createDirectories(partitionDir)
        val logFile = partitionDir.resolve("00000000000000000000.log")

        val batches = messages.mapIndexed { index, (key, messageValue) ->
            encodeMessageBatch(baseOffset = index.toLong(), records = listOf(key to messageValue))
        }

        val combined = KafkaWriter().apply {
            batches.forEach { writeRawBytes(it) }
        }.toByteArray()
        Files.write(logFile, combined)
        return batches
    }

    fun encodeMessageBatch(
        baseOffset: Long = 0L,
        records: List<Pair<String?, String>>,
    ): ByteArray {
        val encodedRecords = records.mapIndexed { idx, (key, messageValue) ->
            encodeRecord(
                offsetDelta = idx,
                key = key?.toByteArray(Charsets.UTF_8),
                value = messageValue.toByteArray(Charsets.UTF_8),
            )
        }
        return encodeRecordBatch(baseOffset = baseOffset, records = encodedRecords)
    }

    fun encodeRecordBatch(baseOffset: Long, records: List<ByteArray>): ByteArray {
        val recordsBytes = KafkaWriter().apply {
            records.forEach { writeRawBytes(it) }
        }.toByteArray()

        // Attributes..records payload (CRC covers from attributes onwards)
        val postCrcBody = KafkaWriter().apply {
            writeInt16(0) // attributes
            writeInt32((records.size - 1).coerceAtLeast(0)) // last_offset_delta
            writeInt64(1_700_000_000_000L) // base_timestamp
            writeInt64(1_700_000_000_000L) // max_timestamp
            writeInt64(-1L) // producer_id
            writeInt16(-1) // producer_epoch
            writeInt32(-1) // base_sequence
            writeInt32(records.size) // records_count
            writeRawBytes(recordsBytes)
        }.toByteArray()

        val crc = CRC32C().apply { update(postCrcBody) }.value.toInt()

        val batchBody = KafkaWriter().apply {
            writeInt32(0) // partition_leader_epoch
            writeInt8(2) // magic = 2
            writeInt32(crc)
            writeRawBytes(postCrcBody)
        }.toByteArray()

        return KafkaWriter().apply {
            writeInt64(baseOffset)
            writeInt32(batchBody.size)
            writeRawBytes(batchBody)
        }.toByteArray()
    }

    private fun encodeTopicRecordValue(name: String, topicId: UUID): ByteArray =
        KafkaWriter()
            .writeUnsignedVarint(1) // frame_version
            .writeUnsignedVarint(2) // TOPIC_RECORD
            .writeUnsignedVarint(0) // version
            .writeCompactString(name)
            .writeUuid(topicId)
            .writeEmptyTagBuffer()
            .toByteArray()

    private fun encodePartitionRecordValue(
        partitionIndex: Int,
        topicId: UUID,
        leaderId: Int,
        leaderEpoch: Int,
    ): ByteArray =
        KafkaWriter()
            .writeUnsignedVarint(1) // frame_version
            .writeUnsignedVarint(3) // PARTITION_RECORD
            .writeUnsignedVarint(1) // version
            .writeInt32(partitionIndex)
            .writeUuid(topicId)
            .writeCompactArray(listOf(leaderId)) { writeInt32(it) } // replicas
            .writeCompactArray(listOf(leaderId)) { writeInt32(it) } // isr
            .writeCompactArray(emptyList<Int>()) { writeInt32(it) } // removing_replicas
            .writeCompactArray(emptyList<Int>()) { writeInt32(it) } // adding_replicas
            .writeInt32(leaderId)
            .writeInt32(leaderEpoch)
            .writeInt32(0) // partition_epoch
            .writeCompactArray(listOf(UUID(0L, 1L))) { writeUuid(it) } // directories
            .writeEmptyTagBuffer()
            .toByteArray()

    private fun encodeRecord(offsetDelta: Int, key: ByteArray? = null, value: ByteArray): ByteArray {
        val body = KafkaWriter().apply {
            writeInt8(0) // attributes
            writeSignedVarint(0) // timestamp_delta
            writeSignedVarint(offsetDelta)
            if (key == null) {
                writeSignedVarint(-1)
            } else {
                writeSignedVarint(key.size)
                writeRawBytes(key)
            }
            writeSignedVarint(value.size)
            writeRawBytes(value)
            writeSignedVarint(0) // headers count = 0
        }.toByteArray()

        return KafkaWriter().apply {
            writeSignedVarint(body.size)
            writeRawBytes(body)
        }.toByteArray()
    }

    private fun KafkaWriter.writeSignedVarint(value: Int): KafkaWriter {
        val zigzag = (value shl 1) xor (value shr 31)
        return writeUnsignedVarint(zigzag)
    }

    fun buildRequestPayload(
        apiKey: Short,
        apiVersion: Short,
        correlationId: Int,
        clientId: String? = "kafka-cli",
        bodyBuilder: KafkaWriter.() -> Unit,
    ): ByteArray =
        KafkaWriter().apply {
            writeInt16(apiKey)
            writeInt16(apiVersion)
            writeInt32(correlationId)
            if (clientId == null) {
                writeInt16(-1)
            } else {
                val bytes = clientId.toByteArray(Charsets.UTF_8)
                writeInt16(bytes.size.toShort())
                writeRawBytes(bytes)
            }
            writeEmptyTagBuffer() // Request Header v2 TAG_BUFFER
            bodyBuilder()
        }.toByteArray()

    fun framePayload(payload: ByteArray): ByteArray =
        ByteBuffer.allocate(4 + payload.size)
            .order(ByteOrder.BIG_ENDIAN)
            .putInt(payload.size)
            .put(payload)
            .array()

    fun buildFetchV16Payload(
        correlationId: Int,
        topics: List<Pair<UUID, List<Int>>>,
        fetchOffset: Long = 0L,
    ): ByteArray = buildRequestPayload(
        apiKey = ApiKey.FETCH.code,
        apiVersion = 16,
        correlationId = correlationId,
    ) {
        writeInt32(500) // max_wait_ms
        writeInt32(1) // min_bytes
        writeInt32(52_428_800) // max_bytes
        writeInt8(0) // isolation_level
        writeInt32(0) // session_id
        writeInt32(-1) // session_epoch
        writeCompactArray(topics) { (topicId, partitions) ->
            writeUuid(topicId)
            writeCompactArray(partitions) { partitionIndex ->
                writeInt32(partitionIndex)
                writeInt32(-1) // current_leader_epoch
                writeInt64(fetchOffset) // fetch_offset
                writeInt32(-1) // last_fetched_epoch
                writeInt64(-1L) // log_start_offset
                writeInt32(1_048_576) // partition_max_bytes
                writeEmptyTagBuffer()
            }
            writeEmptyTagBuffer()
        }
        writeCompactArray(emptyList<Unit>()) {} // forgotten_topics_data
        writeCompactString("") // rack_id
        writeEmptyTagBuffer()
    }

    fun buildProduceV11Payload(
        correlationId: Int,
        transactionalId: String? = null,
        acks: Short = -1,
        timeoutMs: Int = 1_500,
        topics: List<Pair<String, List<Pair<Int, ByteArray?>>>>,
    ): ByteArray = buildRequestPayload(
        apiKey = ApiKey.PRODUCE.code,
        apiVersion = 11,
        correlationId = correlationId,
    ) {
        writeCompactNullableString(transactionalId)
        writeInt16(acks)
        writeInt32(timeoutMs)
        writeCompactArray(topics) { (topicName, partitions) ->
            writeCompactString(topicName)
            writeCompactArray(partitions) { (partitionIndex, recordsBytes) ->
                writeInt32(partitionIndex)
                writeCompactRecords(recordsBytes)
                writeEmptyTagBuffer()
            }
            writeEmptyTagBuffer()
        }
        writeEmptyTagBuffer()
    }
}
