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

    fun readRecordBatchesBytes(
        topicName: String,
        partitionIndex: Int,
        fetchOffset: Long = 0L,
    ): ByteArray {
        val segmentPath = resolveSegmentPath(topicName, partitionIndex)
        if (!Files.isRegularFile(segmentPath)) {
            return EMPTY_BYTES
        }

        val segmentBytes = FileChannel.open(segmentPath, StandardOpenOption.READ).use { channel ->
            val fileSize = channel.size()
            if (fileSize == 0L) {
                return EMPTY_BYTES
            }
            if (fileSize > MAX_SEGMENT_BYTES) {
                throw IOException("Partition log segment exceeds max supported size ($fileSize bytes): $segmentPath")
            }

            val bytes = ByteArray(fileSize.toInt())
            channel.readFully(ByteBuffer.wrap(bytes))
            bytes
        }

        return sliceValidatedBatchesFromOffset(segmentBytes, fetchOffset, segmentPath)
    }

    private fun sliceValidatedBatchesFromOffset(
        segmentBytes: ByteArray,
        fetchOffset: Long,
        segmentPath: Path,
    ): ByteArray {
        val view = ByteBuffer.wrap(segmentBytes).order(ByteOrder.BIG_ENDIAN)
        var cursor = 0
        var startByteOffset = -1

        while (cursor < segmentBytes.size) {
            val remaining = segmentBytes.size - cursor
            if (remaining < RECORD_BATCH_PREAMBLE_BYTES) {
                throw IOException("Truncated RecordBatch preamble at offset=$cursor in $segmentPath")
            }

            val baseOffset = view.getLong(cursor)
            val batchLength = view.getInt(cursor + Int.SIZE_BYTES * 2)
            val totalBatchBytes = RECORD_BATCH_PREAMBLE_BYTES.toLong() + batchLength.toLong()

            if (batchLength < MIN_BATCH_BODY_BYTES || cursor.toLong() + totalBatchBytes > segmentBytes.size) {
                throw IOException(
                    "Invalid or truncated RecordBatch at offset=$cursor in $segmentPath: " +
                        "batchLength=$batchLength, segmentSize=${segmentBytes.size}",
                )
            }

            val lastOffsetDelta = view.getInt(cursor + LAST_OFFSET_DELTA_OFFSET)
            val lastOffset = baseOffset + lastOffsetDelta
            if (startByteOffset == -1 && lastOffset >= fetchOffset) {
                startByteOffset = cursor
            }

            cursor += totalBatchBytes.toInt()
        }

        return when {
            startByteOffset == -1 -> EMPTY_BYTES
            startByteOffset == 0 -> segmentBytes
            else -> segmentBytes.copyOfRange(startByteOffset, segmentBytes.size)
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
        private const val LAST_OFFSET_DELTA_OFFSET = 23 // 8 + 4 + 4 + 1 + 4 + 2
        private const val MAX_SEGMENT_BYTES = 16 * 1024 * 1024L
        private const val MAX_TOPIC_NAME_LENGTH = 249
        private val EMPTY_BYTES = ByteArray(0)
    }
}
