package kafka.metadata

import kafka.protocol.KafkaReader
import kafka.protocol.ProtocolException
import java.nio.file.Files
import java.nio.file.Path
import java.util.UUID

data class PartitionMetadata(
    val partitionIndex: Int,
    val leaderId: Int,
    val leaderEpoch: Int,
    val replicaNodes: List<Int>,
    val isrNodes: List<Int>,
    val directories: List<UUID> = emptyList(),
)

data class TopicMetadata(
    val name: String,
    val topicId: UUID,
    val partitions: List<PartitionMetadata>,
) {
    private val partitionsByIndex: Map<Int, PartitionMetadata> =
        partitions.associateBy { it.partitionIndex }

    fun findPartition(partitionIndex: Int): PartitionMetadata? = partitionsByIndex[partitionIndex]
}

sealed interface PartitionValidationResult {
    data class Valid(
        val topic: TopicMetadata,
        val partition: PartitionMetadata,
    ) : PartitionValidationResult

    data object UnknownTopicOrPartition : PartitionValidationResult
}

class ClusterMetadata(topics: Collection<TopicMetadata>) {
    private val byName: Map<String, TopicMetadata> = topics.associateBy { it.name }
    private val byId: Map<UUID, TopicMetadata> = topics.associateBy { it.topicId }

    val topicCount: Int
        get() = byId.size

    fun findByName(name: String): TopicMetadata? = byName[name]

    fun findById(topicId: UUID): TopicMetadata? = byId[topicId]

    fun validateTopicPartition(topicName: String, partitionIndex: Int): PartitionValidationResult {
        val topic = byName[topicName] ?: return PartitionValidationResult.UnknownTopicOrPartition
        val partition = topic.findPartition(partitionIndex)
            ?: return PartitionValidationResult.UnknownTopicOrPartition
        return PartitionValidationResult.Valid(topic = topic, partition = partition)
    }

    companion object {
        val EMPTY: ClusterMetadata = ClusterMetadata(emptyList())
    }
}

class ClusterMetadataRepository(logDir: Path) {
    private val baseDir: Path = logDir.toAbsolutePath().normalize()
    private val metadataLogPath: Path = baseDir.resolve(METADATA_RELATIVE_PATH).normalize().also { resolved ->
        require(resolved.startsWith(baseDir)) {
            "Resolved metadata path escapes base log directory: $resolved"
        }
    }

    private data class CachedSnapshot(
        val lastModifiedMillis: Long,
        val fileSize: Long,
        val metadata: ClusterMetadata,
    )

    @Volatile
    private var cachedSnapshot: CachedSnapshot? = null

    fun load(): ClusterMetadata {
        if (!Files.isRegularFile(metadataLogPath)) {
            return ClusterMetadata.EMPTY
        }

        val lastModified = Files.getLastModifiedTime(metadataLogPath).toMillis()
        val fileSize = Files.size(metadataLogPath)
        val currentCache = cachedSnapshot
        if (currentCache != null &&
            currentCache.lastModifiedMillis == lastModified &&
            currentCache.fileSize == fileSize
        ) {
            return currentCache.metadata
        }

        val parsed = parseMetadataLog(Files.readAllBytes(metadataLogPath))
        cachedSnapshot = CachedSnapshot(
            lastModifiedMillis = lastModified,
            fileSize = fileSize,
            metadata = parsed,
        )
        return parsed
    }

    private fun parseMetadataLog(bytes: ByteArray): ClusterMetadata {
        val reader = KafkaReader(bytes)
        val topicNamesById = linkedMapOf<UUID, String>()
        val partitionsByTopicId = mutableMapOf<UUID, MutableMap<Int, PartitionMetadata>>()

        while (reader.remaining >= RECORD_BATCH_PREAMBLE_BYTES) {
            reader.readInt64() // base_offset
            val batchLength = reader.readInt32()
            if (batchLength < MIN_BATCH_BODY_BYTES || batchLength > reader.remaining) {
                break
            }

            val batchReader = reader.slice(batchLength, "RecordBatch")
            batchReader.skipBytes(BATCH_HEADER_SKIP_BYTES, "RecordBatchHeader")
            val recordCount = batchReader.readInt32()
            if (recordCount <= 0) continue

            repeat(recordCount) {
                val recordLength = batchReader.readVarint()
                val recordReader = batchReader.slice(recordLength, "MetadataRecord")

                recordReader.readInt8() // attributes
                recordReader.readVarlong() // timestamp_delta
                recordReader.readVarint() // offset_delta

                val keyLength = recordReader.readVarint()
                if (keyLength < -1) {
                    throw ProtocolException("Invalid metadata record key length: $keyLength")
                }
                if (keyLength > 0) {
                    recordReader.skipBytes(keyLength, "MetadataRecordKey")
                }

                val valueLength = recordReader.readVarint()
                if (valueLength < -1) {
                    throw ProtocolException("Invalid metadata record value length: $valueLength")
                }
                if (valueLength > 0) {
                    val valueReader = recordReader.slice(valueLength, "MetadataRecordValue")
                    parseMetadataValue(valueReader, topicNamesById, partitionsByTopicId)
                }
            }
        }

        val topics = topicNamesById.map { (topicId, topicName) ->
            val sortedPartitions = partitionsByTopicId[topicId]
                ?.values
                ?.sortedBy { it.partitionIndex }
                .orEmpty()
            TopicMetadata(
                name = topicName,
                topicId = topicId,
                partitions = sortedPartitions,
            )
        }
        return ClusterMetadata(topics)
    }

    private fun parseMetadataValue(
        valueReader: KafkaReader,
        topicNamesById: MutableMap<UUID, String>,
        partitionsByTopicId: MutableMap<UUID, MutableMap<Int, PartitionMetadata>>,
    ) {
        valueReader.readUnsignedVarint() // frame_version
        val recordType = valueReader.readUnsignedVarint()
        when (recordType) {
            TOPIC_RECORD_TYPE -> {
                valueReader.readUnsignedVarint() // version
                val topicName = valueReader.readCompactString()
                val topicId = valueReader.readUuid()
                topicNamesById[topicId] = topicName
            }

            PARTITION_RECORD_TYPE -> {
                val version = valueReader.readUnsignedVarint()
                val partitionIndex = valueReader.readInt32()
                val topicId = valueReader.readUuid()
                val replicas = valueReader.readCompactArray { it.readInt32() }
                val isr = valueReader.readCompactArray { it.readInt32() }
                valueReader.readCompactArray { it.readInt32() } // removing_replicas
                valueReader.readCompactArray { it.readInt32() } // adding_replicas
                val leaderId = valueReader.readInt32()
                val leaderEpoch = valueReader.readInt32()
                if (valueReader.remaining >= Int.SIZE_BYTES) {
                    valueReader.readInt32() // partition_epoch
                }
                val directories = if (version >= 1 && valueReader.remaining > 0) {
                    valueReader.readCompactArray { it.readUuid() }
                } else {
                    emptyList()
                }

                partitionsByTopicId
                    .getOrPut(topicId) { mutableMapOf() }[partitionIndex] = PartitionMetadata(
                    partitionIndex = partitionIndex,
                    leaderId = leaderId,
                    leaderEpoch = leaderEpoch,
                    replicaNodes = replicas,
                    isrNodes = isr,
                    directories = directories,
                )
            }
        }
    }

    companion object {
        private const val METADATA_RELATIVE_PATH = "__cluster_metadata-0/00000000000000000000.log"
        private const val RECORD_BATCH_PREAMBLE_BYTES = 12 // base_offset (8) + batch_length (4)
        private const val BATCH_HEADER_SKIP_BYTES = 45 // partition_leader_epoch..base_sequence
        private const val MIN_BATCH_BODY_BYTES = 49 // BATCH_HEADER_SKIP_BYTES (45) + records_count (4)
        private const val TOPIC_RECORD_TYPE = 2
        private const val PARTITION_RECORD_TYPE = 3
    }
}
