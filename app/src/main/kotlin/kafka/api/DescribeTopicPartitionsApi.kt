package kafka.api

import kafka.metadata.ClusterMetadata
import kafka.metadata.PartitionMetadata
import kafka.protocol.ApiKey
import kafka.protocol.ErrorCode
import kafka.protocol.KafkaReader
import kafka.protocol.KafkaWriter
import kafka.protocol.RequestHeader
import kafka.protocol.writeResponseHeaderV1
import java.util.UUID

data class DescribeTopicPartitionsRequest(
    val topicNames: List<String>,
)

object DescribeTopicPartitionsApi {
    private val NULL_TOPIC_ID: UUID = UUID(0L, 0L)
    private const val NULL_CURSOR: Byte = -1

    fun parseRequest(reader: KafkaReader): DescribeTopicPartitionsRequest {
        val topicNames = reader.readCompactArray { elem ->
            val name = elem.readCompactString()
            elem.skipTagBuffer()
            name
        }
        if (reader.remaining >= Int.SIZE_BYTES) {
            reader.readInt32() // response_partition_limit
        }
        if (reader.remaining >= Byte.SIZE_BYTES) {
            val cursorPresent = reader.readInt8()
            if (cursorPresent >= 0) {
                reader.readCompactString() // topic_name
                reader.readInt32() // partition_index
                reader.skipTagBuffer()
            }
        }
        if (reader.remaining > 0) {
            reader.skipTagBuffer()
        }
        return DescribeTopicPartitionsRequest(topicNames = topicNames)
    }

    fun handle(
        header: RequestHeader,
        reader: KafkaReader,
        metadata: ClusterMetadata,
    ): ByteArray {
        if (!ApiKey.DESCRIBE_TOPIC_PARTITIONS.isVersionSupported(header.apiVersion)) {
            return ApiVersionsApi.handle(header)
        }

        val request = parseRequest(reader)
        val sortedTopics = request.topicNames.sorted()

        return KafkaWriter()
            .writeResponseHeaderV1(header.correlationId)
            .writeInt32(0) // throttle_time_ms
            .writeCompactArray(sortedTopics) { topicName ->
                val topic = metadata.findByName(topicName)
                if (topic == null) {
                    writeInt16(ErrorCode.UNKNOWN_TOPIC_OR_PARTITION.code)
                    writeCompactString(topicName)
                    writeUuid(NULL_TOPIC_ID)
                    writeBoolean(false) // is_internal
                    writeCompactArray(emptyList<PartitionMetadata>()) {}
                    writeInt32(0) // topic_authorized_operations
                    writeEmptyTagBuffer()
                } else {
                    writeInt16(ErrorCode.NONE.code)
                    writeCompactString(topic.name)
                    writeUuid(topic.topicId)
                    writeBoolean(false) // is_internal
                    writeCompactArray(topic.partitions) { partition ->
                        writePartition(partition)
                    }
                    writeInt32(0) // topic_authorized_operations
                    writeEmptyTagBuffer()
                }
            }
            .writeInt8(NULL_CURSOR) // next_cursor = null (-1)
            .writeEmptyTagBuffer()
            .toFramedMessage()
    }

    private fun KafkaWriter.writePartition(partition: PartitionMetadata) {
        writeInt16(ErrorCode.NONE.code)
        writeInt32(partition.partitionIndex)
        writeInt32(partition.leaderId)
        writeInt32(partition.leaderEpoch)
        writeCompactArray(partition.replicaNodes) { writeInt32(it) }
        writeCompactArray(partition.isrNodes) { writeInt32(it) }
        writeCompactArray(emptyList<Int>()) { writeInt32(it) } // eligible_leader_replicas
        writeCompactArray(emptyList<Int>()) { writeInt32(it) } // last_known_elr
        writeCompactArray(emptyList<Int>()) { writeInt32(it) } // offline_replicas
        writeEmptyTagBuffer()
    }
}
