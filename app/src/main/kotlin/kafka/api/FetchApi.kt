package kafka.api

import kafka.metadata.ClusterMetadata
import kafka.protocol.ApiKey
import kafka.protocol.ErrorCode
import kafka.protocol.KafkaReader
import kafka.protocol.KafkaWriter
import kafka.protocol.RequestHeader
import kafka.protocol.writeResponseHeaderV1
import kafka.storage.PartitionLogStore
import java.util.UUID

data class FetchPartitionRequest(
    val partitionIndex: Int,
    val currentLeaderEpoch: Int,
    val fetchOffset: Long,
    val lastFetchedEpoch: Int,
    val logStartOffset: Long,
    val partitionMaxBytes: Int,
)

data class FetchTopicRequest(
    val topicId: UUID,
    val partitions: List<FetchPartitionRequest>,
)

data class ForgottenTopic(
    val topicId: UUID,
    val partitions: List<Int>,
)

data class FetchRequest(
    val maxWaitMs: Int,
    val minBytes: Int,
    val maxBytes: Int,
    val isolationLevel: Byte,
    val sessionId: Int,
    val sessionEpoch: Int,
    val topics: List<FetchTopicRequest>,
    val forgottenTopics: List<ForgottenTopic>,
    val rackId: String,
)

private class FetchPartitionResponse(
    val partitionIndex: Int,
    val errorCode: ErrorCode,
    val highWatermark: Long,
    val lastStableOffset: Long,
    val logStartOffset: Long,
    val preferredReadReplica: Int,
    val recordsBytes: ByteArray?,
)

private class FetchTopicResponse(
    val topicId: UUID,
    val partitions: List<FetchPartitionResponse>,
)

object FetchApi {
    fun parseRequest(reader: KafkaReader): FetchRequest {
        val maxWaitMs = reader.readInt32()
        val minBytes = reader.readInt32()
        val maxBytes = reader.readInt32()
        val isolationLevel = reader.readInt8()
        val sessionId = reader.readInt32()
        val sessionEpoch = reader.readInt32()

        val topics = reader.readCompactArray { topicReader ->
            val topicId = topicReader.readUuid()
            val partitions = topicReader.readCompactArray { partReader ->
                val partition = FetchPartitionRequest(
                    partitionIndex = partReader.readInt32(),
                    currentLeaderEpoch = partReader.readInt32(),
                    fetchOffset = partReader.readInt64(),
                    lastFetchedEpoch = partReader.readInt32(),
                    logStartOffset = partReader.readInt64(),
                    partitionMaxBytes = partReader.readInt32(),
                )
                partReader.skipTagBuffer()
                partition
            }
            topicReader.skipTagBuffer()
            FetchTopicRequest(topicId = topicId, partitions = partitions)
        }

        val forgottenTopics = if (reader.remaining > 0) {
            reader.readCompactArray { forgottenReader ->
                val topicId = forgottenReader.readUuid()
                val partitions = forgottenReader.readCompactArray { it.readInt32() }
                forgottenReader.skipTagBuffer()
                ForgottenTopic(topicId = topicId, partitions = partitions)
            }
        } else {
            emptyList()
        }

        val rackId = if (reader.remaining > 0) reader.readCompactString() else ""
        if (reader.remaining > 0) {
            reader.skipTagBuffer()
        }

        return FetchRequest(
            maxWaitMs = maxWaitMs,
            minBytes = minBytes,
            maxBytes = maxBytes,
            isolationLevel = isolationLevel,
            sessionId = sessionId,
            sessionEpoch = sessionEpoch,
            topics = topics,
            forgottenTopics = forgottenTopics,
            rackId = rackId,
        )
    }

    fun handle(
        header: RequestHeader,
        reader: KafkaReader,
        metadata: ClusterMetadata,
        partitionLogStore: PartitionLogStore,
    ): ByteArray {
        if (!ApiKey.FETCH.isVersionSupported(header.apiVersion)) {
            return writeFetchResponse(
                correlationId = header.correlationId,
                topLevelError = ErrorCode.UNSUPPORTED_VERSION,
                topicResponses = emptyList(),
            )
        }

        val request = parseRequest(reader)
        val topicResponses = request.topics.map { topicRequest ->
            buildTopicResponse(topicRequest, metadata, partitionLogStore)
        }

        return writeFetchResponse(
            correlationId = header.correlationId,
            topLevelError = ErrorCode.NONE,
            topicResponses = topicResponses,
        )
    }

    private fun buildTopicResponse(
        topicRequest: FetchTopicRequest,
        metadata: ClusterMetadata,
        partitionLogStore: PartitionLogStore,
    ): FetchTopicResponse {
        val topicMetadata = metadata.findById(topicRequest.topicId)
        val requestedPartitions = topicRequest.partitions.ifEmpty {
            listOf(
                FetchPartitionRequest(
                    partitionIndex = 0,
                    currentLeaderEpoch = -1,
                    fetchOffset = 0L,
                    lastFetchedEpoch = -1,
                    logStartOffset = -1L,
                    partitionMaxBytes = 0,
                ),
            )
        }

        val partitionResponses = if (topicMetadata == null) {
            requestedPartitions.map { reqPartition ->
                FetchPartitionResponse(
                    partitionIndex = reqPartition.partitionIndex,
                    errorCode = ErrorCode.UNKNOWN_TOPIC_ID,
                    highWatermark = -1L,
                    lastStableOffset = -1L,
                    logStartOffset = -1L,
                    preferredReadReplica = -1,
                    recordsBytes = null,
                )
            }
        } else {
            requestedPartitions.map { reqPartition ->
                val batchesBytes = partitionLogStore.readRecordBatchesBytes(
                    topicName = topicMetadata.name,
                    partitionIndex = reqPartition.partitionIndex,
                    fetchOffset = reqPartition.fetchOffset,
                )
                FetchPartitionResponse(
                    partitionIndex = reqPartition.partitionIndex,
                    errorCode = ErrorCode.NONE,
                    highWatermark = 0L,
                    lastStableOffset = 0L,
                    logStartOffset = 0L,
                    preferredReadReplica = -1,
                    recordsBytes = batchesBytes,
                )
            }
        }

        return FetchTopicResponse(
            topicId = topicRequest.topicId,
            partitions = partitionResponses,
        )
    }

    private fun writeFetchResponse(
        correlationId: Int,
        topLevelError: ErrorCode,
        topicResponses: List<FetchTopicResponse>,
    ): ByteArray =
        KafkaWriter()
            .writeResponseHeaderV1(correlationId)
            .writeInt32(0) // throttle_time_ms
            .writeInt16(topLevelError.code)
            .writeInt32(0) // session_id
            .writeCompactArray(topicResponses) { topicResponse ->
                writeUuid(topicResponse.topicId)
                writeCompactArray(topicResponse.partitions) { part ->
                    writeInt32(part.partitionIndex)
                    writeInt16(part.errorCode.code)
                    writeInt64(part.highWatermark)
                    writeInt64(part.lastStableOffset)
                    writeInt64(part.logStartOffset)
                    writeCompactArray(emptyList<Unit>()) {} // aborted_transactions
                    writeInt32(part.preferredReadReplica)
                    writeCompactRecords(part.recordsBytes)
                    writeEmptyTagBuffer()
                }
                writeEmptyTagBuffer()
            }
            .writeEmptyTagBuffer()
            .toFramedMessage()
}
