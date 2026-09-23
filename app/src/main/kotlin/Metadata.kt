import java.io.File
import java.nio.ByteBuffer
import java.util.UUID

const val METADATA_LOG_PATH =
    "/tmp/kraft-combined-logs/__cluster_metadata-0/00000000000000000000.log"

private const val BATCH_HEADER_SKIP = 45          // do fim de batch_length até records_count
private const val TOPIC_RECORD: Int = 2
private const val PARTITION_RECORD: Int = 3

// ── Modelo ───────────────────────────────────────────────────────────────────

data class PartitionMetadata(
    val partitionIndex: Int,
    val leaderId: Int,
    val leaderEpoch: Int,
    val replicaNodes: List<Int>,
    val isrNodes: List<Int>,
)

data class TopicMetadata(
    val name: String,
    val topicId: UUID,
    val partitions: List<PartitionMetadata>,
)

// ── Decodificadores específicos do log ───────────────────────────────────────

/** Varint zigzag: usado nos campos do record, diferente do varint sem sinal do protocolo. */
fun ByteBuffer.getVarint(): Int {
    val raw = getUnsignedVarint()
    return (raw ushr 1) xor -(raw and 1)
}

fun ByteBuffer.getVarlong(): Long {
    var raw = 0L
    var shift = 0
    while (true) {
        val b = get().toInt()
        raw = raw or ((b and 0x7F).toLong() shl shift)
        if (b and 0x80 == 0) break
        shift += 7
        require(shift <= 63) { "malformed varlong" }
    }
    return (raw ushr 1) xor -(raw and 1)
}

fun ByteBuffer.getUuid(): UUID = UUID(getLong(), getLong())

fun ByteBuffer.getCompactInt32Array(): List<Int> {
    val n = getUnsignedVarint() - 1
    return if (n <= 0) emptyList() else List(n) { getInt() }
}

// ── Parser ───────────────────────────────────────────────────────────────────

fun loadClusterMetadata(path: String = METADATA_LOG_PATH): Map<String, TopicMetadata> {
    val file = File(path)
    if (!file.exists()) {
        System.err.println("metadata log not found at $path")
        return emptyMap()
    }

    val names = mutableMapOf<UUID, String>()
    val partitions = mutableMapOf<UUID, MutableList<PartitionMetadata>>()
    val buf = ByteBuffer.wrap(file.readBytes())

    while (buf.remaining() > 12) {
        buf.long                                   // base_offset
        val batchLength = buf.int
        if (batchLength <= 0 || batchLength > buf.remaining()) break
        val batchEnd = buf.position() + batchLength

        buf.position(buf.position() + BATCH_HEADER_SKIP)
        val recordCount = buf.int

        repeat(recordCount) {
            val length = buf.getVarint()
            val recordEnd = buf.position() + length

            buf.get()                              // attributes
            buf.getVarlong()                       // timestamp_delta
            buf.getVarint()                        // offset_delta
            val keyLength = buf.getVarint()
            if (keyLength > 0) buf.position(buf.position() + keyLength)
            buf.getVarint()                        // value_length

            buf.get()                              // frame_version
            when (buf.get().toInt()) {
                TOPIC_RECORD -> {
                    buf.get()                      // version
                    val name = buf.getCompactString()
                    names[buf.getUuid()] = name
                }
                PARTITION_RECORD -> {
                    buf.get()                      // version
                    val partitionIndex = buf.int
                    val topicId = buf.getUuid()
                    val replicas = buf.getCompactInt32Array()
                    val isr = buf.getCompactInt32Array()
                    buf.getCompactInt32Array()     // removing_replicas
                    buf.getCompactInt32Array()     // adding_replicas
                    val leader = buf.int
                    val leaderEpoch = buf.int
                    partitions.getOrPut(topicId) { mutableListOf() }
                        .add(PartitionMetadata(partitionIndex, leader, leaderEpoch, replicas, isr))
                }
            }

            buf.position(recordEnd)                // ignora o que não foi decodificado
        }

        buf.position(batchEnd)
    }

    return names.entries.associate { (id, name) ->
        name to TopicMetadata(
            name = name,
            topicId = id,
            partitions = partitions[id].orEmpty().sortedBy { it.partitionIndex },
        )
    }
}