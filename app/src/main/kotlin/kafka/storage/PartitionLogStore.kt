package kafka.storage

import java.io.EOFException
import java.io.IOException
import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.nio.channels.FileChannel
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardOpenOption

class PartitionLogStore(logDir: Path) {
    private val baseDir: Path = logDir.toAbsolutePath().normalize()

    fun readSingleBatchBytes(topicName: String, partitionIndex: Int): ByteArray {
        val segmentPath = resolveSegmentPath(topicName, partitionIndex)
        if (!Files.isRegularFile(segmentPath)) {
            return EMPTY_BYTES
        }

        FileChannel.open(segmentPath, StandardOpenOption.READ).use { channel ->
            val fileSize = channel.size()
            if (fileSize == 0L) {
                return EMPTY_BYTES
            }
            if (fileSize < RECORD_BATCH_PREAMBLE_BYTES) {
                throw IOException("Truncated RecordBatch preamble in $segmentPath (size=$fileSize)")
            }

            val preamble = ByteBuffer.allocate(RECORD_BATCH_PREAMBLE_BYTES).order(ByteOrder.BIG_ENDIAN)
            channel.readFully(preamble)
            preamble.flip()

            preamble.long // base_offset
            val batchLength = preamble.int
            val totalBatchBytes = RECORD_BATCH_PREAMBLE_BYTES.toLong() + batchLength.toLong()

            if (batchLength < MIN_BATCH_BODY_BYTES ||
                totalBatchBytes > fileSize ||
                totalBatchBytes > MAX_BATCH_BYTES
            ) {
                throw IOException(
                    "Invalid or truncated RecordBatch in $segmentPath: batchLength=$batchLength, fileSize=$fileSize",
                )
            }

            val fullBatch = ByteArray(totalBatchBytes.toInt())
            preamble.rewind()
            preamble.get(fullBatch, 0, RECORD_BATCH_PREAMBLE_BYTES)

            val bodyBuffer = ByteBuffer.wrap(fullBatch, RECORD_BATCH_PREAMBLE_BYTES, batchLength)
            channel.readFully(bodyBuffer)
            return fullBatch
        }
    }

    private fun resolveSegmentPath(topicName: String, partitionIndex: Int): Path {
        require(partitionIndex >= 0) { "Invalid negative partition index: $partitionIndex" }
        require(isValidTopicName(topicName)) { "Invalid topic name: '$topicName'" }

        val resolved = baseDir
            .resolve("$topicName-$partitionIndex")
            .resolve(SEGMENT_FILE_NAME)
            .normalize()

        require(resolved.startsWith(baseDir)) {
            "Resolved partition log path escapes base directory: $resolved"
        }
        return resolved
    }

    private fun isValidTopicName(name: String): Boolean =
        name.isNotEmpty() &&
            name.length <= MAX_TOPIC_NAME_LENGTH &&
            name != "." &&
            name != ".." &&
            name.all { ch -> ch.isLetterOrDigit() || ch == '.' || ch == '_' || ch == '-' }

    private fun FileChannel.readFully(target: ByteBuffer) {
        while (target.hasRemaining()) {
            val read = read(target)
            if (read < 0) {
                throw EOFException("Unexpected EOF while reading partition log")
            }
        }
    }

    companion object {
        private const val SEGMENT_FILE_NAME = "00000000000000000000.log"
        private const val RECORD_BATCH_PREAMBLE_BYTES = 12 // base_offset (8) + batch_length (4)
        private const val MIN_BATCH_BODY_BYTES = 49 // 45-byte batch header + 4-byte records_count
        private const val MAX_BATCH_BYTES = 16 * 1024 * 1024L
        private const val MAX_TOPIC_NAME_LENGTH = 249
        private val EMPTY_BYTES = ByteArray(0)
    }
}
