package kafka.storage

import kafka.protocol.ProtocolException
import java.io.EOFException
import java.io.IOException
import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.nio.channels.FileChannel
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardOpenOption
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.locks.ReentrantReadWriteLock
import kotlin.concurrent.read
import kotlin.concurrent.write

data class AppendResult(
    val baseOffset: Long,
    val logStartOffset: Long,
)

class PartitionLogStore(logDir: Path) {
    private val baseDir: Path = logDir.toAbsolutePath().normalize()

    private data class PartitionKey(
        val topicName: String,
        val partitionIndex: Int,
    )

    private val partitionLocks = ConcurrentHashMap<PartitionKey, ReentrantReadWriteLock>()

    private fun lockFor(topicName: String, partitionIndex: Int): ReentrantReadWriteLock =
        partitionLocks.computeIfAbsent(PartitionKey(topicName, partitionIndex)) { ReentrantReadWriteLock() }

    fun readRecordBatchesBytes(
        topicName: String,
        partitionIndex: Int,
        fetchOffset: Long = 0L,
    ): ByteArray {
        val segmentPath = resolveSegmentPath(topicName, partitionIndex)
        return lockFor(topicName, partitionIndex).read {
            if (!Files.isRegularFile(segmentPath)) {
                return@read EMPTY_BYTES
            }

            val segmentBytes = FileChannel.open(segmentPath, StandardOpenOption.READ).use { channel ->
                val fileSize = channel.size()
                if (fileSize == 0L) {
                    return@read EMPTY_BYTES
                }
                if (fileSize > MAX_SEGMENT_BYTES) {
                    throw IOException("Partition log segment exceeds max supported size ($fileSize bytes): $segmentPath")
                }

                val bytes = ByteArray(fileSize.toInt())
                channel.readFully(ByteBuffer.wrap(bytes))
                bytes
            }

            sliceValidatedBatchesFromOffset(segmentBytes, fetchOffset, segmentPath)
        }
    }

    fun appendRecordBatches(
        topicName: String,
        partitionIndex: Int,
        recordsBytes: ByteArray?,
    ): AppendResult {
        val segmentPath = resolveSegmentPath(topicName, partitionIndex)
        if (recordsBytes == null || recordsBytes.isEmpty()) {
            return AppendResult(baseOffset = 0L, logStartOffset = 0L)
        }

        val batchSpans = validateIncomingBatches(recordsBytes)

        return lockFor(topicName, partitionIndex).write {
            Files.createDirectories(segmentPath.parent)

            FileChannel.open(
                segmentPath,
                StandardOpenOption.CREATE,
                StandardOpenOption.READ,
                StandardOpenOption.WRITE,
            ).use { channel ->
                val existingNextOffset = computeNextOffset(channel, segmentPath)
                val preparedBytes = assignSequentialOffsets(recordsBytes, batchSpans, existingNextOffset)

                channel.position(channel.size())
                channel.writeFully(ByteBuffer.wrap(preparedBytes))

                AppendResult(
                    baseOffset = existingNextOffset,
                    logStartOffset = 0L,
                )
            }
        }
    }

    private data class BatchSpan(
        val byteOffset: Int,
        val lastOffsetDelta: Int,
    )

    private fun validateIncomingBatches(recordsBytes: ByteArray): List<BatchSpan> {
        val view = ByteBuffer.wrap(recordsBytes).order(ByteOrder.BIG_ENDIAN)
        val spans = mutableListOf<BatchSpan>()
        var cursor = 0

        while (cursor < recordsBytes.size) {
            val remaining = recordsBytes.size - cursor
            if (remaining < RECORD_BATCH_PREAMBLE_BYTES) {
                throw ProtocolException("Truncated incoming RecordBatch preamble at offset=$cursor")
            }

            val batchLength = view.getInt(cursor + Long.SIZE_BYTES)
            val totalBatchBytes = RECORD_BATCH_PREAMBLE_BYTES.toLong() + batchLength.toLong()
            if (batchLength < MIN_BATCH_BODY_BYTES || cursor.toLong() + totalBatchBytes > recordsBytes.size) {
                throw ProtocolException(
                    "Invalid incoming RecordBatch length=$batchLength at offset=$cursor (payload=${recordsBytes.size})",
                )
            }

            val lastOffsetDelta = view.getInt(cursor + LAST_OFFSET_DELTA_OFFSET)
            if (lastOffsetDelta < 0) {
                throw ProtocolException("Invalid negative lastOffsetDelta=$lastOffsetDelta in RecordBatch")
            }

            spans += BatchSpan(byteOffset = cursor, lastOffsetDelta = lastOffsetDelta)
            cursor += totalBatchBytes.toInt()
        }

        return spans
    }

    private fun computeNextOffset(channel: FileChannel, segmentPath: Path): Long {
        val fileSize = channel.size()
        if (fileSize == 0L) return 0L
        if (fileSize > MAX_SEGMENT_BYTES) {
            throw IOException("Partition log segment exceeds max supported size ($fileSize bytes): $segmentPath")
        }

        channel.position(0L)
        val existingBytes = ByteArray(fileSize.toInt())
        channel.readFully(ByteBuffer.wrap(existingBytes))

        val view = ByteBuffer.wrap(existingBytes).order(ByteOrder.BIG_ENDIAN)
        var cursor = 0
        var nextOffset = 0L

        while (cursor < existingBytes.size) {
            if (existingBytes.size - cursor < RECORD_BATCH_PREAMBLE_BYTES) {
                throw IOException("Truncated existing RecordBatch preamble at offset=$cursor in $segmentPath")
            }
            val baseOffset = view.getLong(cursor)
            val batchLength = view.getInt(cursor + Long.SIZE_BYTES)
            val totalBatchBytes = RECORD_BATCH_PREAMBLE_BYTES.toLong() + batchLength.toLong()
            if (batchLength < MIN_BATCH_BODY_BYTES || cursor.toLong() + totalBatchBytes > existingBytes.size) {
                throw IOException("Corrupted existing RecordBatch at offset=$cursor in $segmentPath")
            }
            val lastOffsetDelta = view.getInt(cursor + LAST_OFFSET_DELTA_OFFSET)
            nextOffset = maxOf(nextOffset, baseOffset + lastOffsetDelta + 1L)
            cursor += totalBatchBytes.toInt()
        }

        return nextOffset
    }

    private fun assignSequentialOffsets(
        recordsBytes: ByteArray,
        spans: List<BatchSpan>,
        startingOffset: Long,
    ): ByteArray {
        val copy = recordsBytes.copyOf()
        val view = ByteBuffer.wrap(copy).order(ByteOrder.BIG_ENDIAN)
        var currentBaseOffset = startingOffset

        for (span in spans) {
            view.putLong(span.byteOffset, currentBaseOffset)
            currentBaseOffset += span.lastOffsetDelta + 1L
        }
        return copy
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
            val batchLength = view.getInt(cursor + Long.SIZE_BYTES)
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

    private fun FileChannel.writeFully(source: ByteBuffer) {
        while (source.hasRemaining()) {
            write(source)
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
