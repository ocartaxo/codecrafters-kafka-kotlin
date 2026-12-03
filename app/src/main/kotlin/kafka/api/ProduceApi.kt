package kafka.api

import kafka.metadata.ClusterMetadata
import kafka.metadata.PartitionValidationResult
import kafka.protocol.ApiKey
import kafka.protocol.ErrorCode
import kafka.protocol.KafkaReader
import kafka.protocol.KafkaWriter
import kafka.protocol.RequestHeader
import kafka.protocol.writeResponseHeaderV1

data class ProducePartitionRequest(
    val partitionIndex: Int,
    val recordsBytes: ByteArray?,
) {
    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (other !is ProducePartitionRequest) return false
        return partitionIndex == other.partitionIndex &&
            (recordsBytes contentEquals other.recordsBytes)
    }

    override fun hashCode(): Int =
        31 * partitionIndex + (recordsBytes?.contentHashCode() ?: 0)
}

data class ProduceTopicRequest(
    val name: String,
    val partitions: List<ProducePartitionRequest>,
)

data class ProduceRequest(
    val transactionalId: String?,
    val acks: Short,
    val timeoutMs: Int,
    val topics: List<ProduceTopicRequest>,
)

private data class ProducePartitionResponse(
    val partitionIndex: Int,
    val errorCode: ErrorCode,
    val baseOffset: Long,
    val logAppendTimeMs: Long,
    val logStartOffset: Long,
    val errorMessage: String? = null,
)

private data class ProduceTopicResponse(
    val name: String,
    val partitions: List<ProducePartitionResponse>,
)

object ProduceApi {
    fun parseRequest(reader: KafkaReader): ProduceRequest {
        val transactionalId = reader.readCompactNullableString()
        val acks = reader.readInt16()
        val timeoutMs = reader.readInt32()

        val topics = reader.readCompactArray { topicReader ->
            val topicName = topicReader.readCompactString()
            val partitions = topicReader.readCompactArray { partReader ->
                val partitionIndex = partReader.readInt32()
                val recordsBytes = partReader.readCompactNullableBytes()
                partReader.skipTagBuffer()
                ProducePartitionRequest(
                    partitionIndex = partitionIndex,
                    recordsBytes = recordsBytes,
                )
            }
            topicReader.skipTagBuffer()
            ProduceTopicRequest(name = topicName, partitions = partitions)
        }

        if (reader.remaining > 0) {
            reader.skipTagBuffer()
        }

        return ProduceRequest(
            transactionalId = transactionalId,
            acks = acks,
            timeoutMs = timeoutMs,
            topics = topics,
        )
    }

    fun handle(
        header: RequestHeader,
        reader: KafkaReader,
        metadata: ClusterMetadata,
    ): ByteArray {
        if (!ApiKey.PRODUCE.isVersionSupported(header.apiVersion)) {
            return ApiVersionsApi.handle(header)
        }

        val request = parseRequest(reader)
        val topicResponses = request.topics.map { topic ->
            ProduceTopicResponse(
                name = topic.name,
                partitions = topic.partitions.map { partition ->
                    buildPartitionResponse(topic.name, partition, metadata)
                },
            )
        }

        return writeProduceResponse(header.correlationId, topicResponses)
    }

    private fun buildPartitionResponse(
        topicName: String,
        partition: ProducePartitionRequest,
        metadata: ClusterMetadata,
    ): ProducePartitionResponse =
        when (metadata.validateTopicPartition(topicName, partition.partitionIndex)) {
            PartitionValidationResult.UnknownTopicOrPartition -> ProducePartitionResponse(
                partitionIndex = partition.partitionIndex,
                errorCode = ErrorCode.UNKNOWN_TOPIC_OR_PARTITION,
                baseOffset = -1L,
                logAppendTimeMs = -1L,
                logStartOffset = -1L,
            )

            is PartitionValidationResult.Valid -> ProducePartitionResponse(
                partitionIndex = partition.partitionIndex,
                errorCode = ErrorCode.NONE,
                baseOffset = 0L,
                logAppendTimeMs = -1L,
                logStartOffset = 0L,
            )
        }

    private fun writeProduceResponse(
        correlationId: Int,
        topicResponses: List<ProduceTopicResponse>,
    ): ByteArray =
        KafkaWriter()
            .writeResponseHeaderV1(correlationId)
            .writeCompactArray(topicResponses) { topic ->
                writeCompactString(topic.name)
                writeCompactArray(topic.partitions) { part ->
                    writeInt32(part.partitionIndex)
                    writeInt16(part.errorCode.code)
                    writeInt64(part.baseOffset)
                    writeInt64(part.logAppendTimeMs)
                    writeInt64(part.logStartOffset)
                    writeCompactArray(emptyList<Unit>()) {} // record_errors
                    writeCompactNullableString(part.errorMessage)
                    writeEmptyTagBuffer()
                }
                writeEmptyTagBuffer()
            }
            .writeInt32(0) // throttle_time_ms
            .writeEmptyTagBuffer()
            .toFramedMessage()
}
