package kafka

import kafka.protocol.KafkaReader
import kafka.protocol.KafkaWriter
import kafka.protocol.ProtocolException
import kafka.storage.PartitionLogStore
import org.junit.jupiter.api.Assertions.assertArrayEquals
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.io.IOException
import java.nio.file.Files
import java.nio.file.Path
import java.util.concurrent.Callable
import java.util.concurrent.Executors

class PartitionLogStoreTest {

    @Test
    fun `returns empty ByteArray when partition log file does not exist or is empty`(@TempDir tempDir: Path) {
        val store = PartitionLogStore(tempDir)

        assertEquals(0, store.readRecordBatchesBytes("nonexistent-topic", 0).size)

        TestLogFixtures.writeEmptyTopicLog(tempDir, "empty-topic", 0)
        assertEquals(0, store.readRecordBatchesBytes("empty-topic", 0).size)
    }

    @Test
    fun `reads exact single RecordBatch bytes from partition log on disk`(@TempDir tempDir: Path) {
        val expectedBatch = TestLogFixtures.writeSingleMessageTopicLog(
            logDir = tempDir,
            topicName = "orders",
            partitionIndex = 0,
            messageValue = "Hello Kafka!",
        )
        val store = PartitionLogStore(tempDir)

        val actualBatch = store.readRecordBatchesBytes("orders", 0)
        assertArrayEquals(expectedBatch, actualBatch)
    }

    @Test
    fun `reads all concatenated RecordBatches and honors fetchOffset`(@TempDir tempDir: Path) {
        val batches = TestLogFixtures.writeMultipleMessagesTopicLog(
            logDir = tempDir,
            topicName = "events",
            partitionIndex = 2,
            messages = listOf(
                null to "first-message",
                "k2" to "second-message",
                null to "third-message",
            ),
        )
        val store = PartitionLogStore(tempDir)

        val expectedAll = KafkaWriter().apply { batches.forEach { writeRawBytes(it) } }.toByteArray()
        assertArrayEquals(expectedAll, store.readRecordBatchesBytes("events", 2, fetchOffset = 0L))

        val expectedFromOffset1 = KafkaWriter().apply {
            writeRawBytes(batches[1])
            writeRawBytes(batches[2])
        }.toByteArray()
        assertArrayEquals(expectedFromOffset1, store.readRecordBatchesBytes("events", 2, fetchOffset = 1L))

        assertEquals(0, store.readRecordBatchesBytes("events", 2, fetchOffset = 10L).size)
    }

    @Test
    fun `appends single RecordBatch to disk and preserves thread safety under concurrent writes`(@TempDir tempDir: Path) {
        val store = PartitionLogStore(tempDir)
        val singleBatch = TestLogFixtures.encodeMessageBatch(baseOffset = 0L, records = listOf(null to "persisted-record"))

        val result = store.appendRecordBatches("payments", 0, singleBatch)
        assertEquals(0L, result.baseOffset)
        assertEquals(0L, result.logStartOffset)

        val logPath = tempDir.resolve("payments-0/00000000000000000000.log")
        assertArrayEquals(singleBatch, Files.readAllBytes(logPath))

        // Concurrent appends from 8 virtual threads to partition 1
        Executors.newVirtualThreadPerTaskExecutor().use { pool ->
            val tasks = (0 until 8).map { idx ->
                Callable {
                    val batch = TestLogFixtures.encodeMessageBatch(0L, listOf(null to "concurrent-$idx"))
                    store.appendRecordBatches("payments", 1, batch).baseOffset
                }
            }
            val assignedOffsets = pool.invokeAll(tasks).map { it.get() }.sorted()
            assertEquals((0L until 8L).toList(), assignedOffsets)
        }

        val concurrentBytes = store.readRecordBatchesBytes("payments", 1)
        val reader = KafkaReader(concurrentBytes)
        val onDiskOffsets = mutableListOf<Long>()
        while (reader.remaining > 0) {
            onDiskOffsets += reader.readInt64()
            val batchLength = reader.readInt32()
            reader.skipBytes(batchLength, "ConcurrentBatchBody")
        }
        assertEquals((0L until 8L).toList(), onDiskOffsets)
    }

    @Test
    fun `rejects malformed RecordBatch before creating directories or files on disk`(@TempDir tempDir: Path) {
        val store = PartitionLogStore(tempDir)
        val malformedBatch = byteArrayOf(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0)

        assertThrows(ProtocolException::class.java) {
            store.appendRecordBatches("bad-payload", 0, malformedBatch)
        }
        assertFalse(Files.exists(tempDir.resolve("bad-payload-0")))
    }

    @Test
    fun `rejects path traversal and invalid topic or partition identifiers`(@TempDir tempDir: Path) {
        val store = PartitionLogStore(tempDir)

        assertThrows(IllegalArgumentException::class.java) {
            store.readRecordBatchesBytes("../etc/passwd", 0)
        }
        assertThrows(IllegalArgumentException::class.java) {
            store.appendRecordBatches("../etc/passwd", 0, ByteArray(0))
        }
        assertThrows(IllegalArgumentException::class.java) {
            store.readRecordBatchesBytes("..", 0)
        }
        assertThrows(IllegalArgumentException::class.java) {
            store.readRecordBatchesBytes("nested/topic", 0)
        }
        assertThrows(IllegalArgumentException::class.java) {
            store.readRecordBatchesBytes("valid-topic", -1)
        }
    }

    @Test
    fun `throws IOException when any on-disk RecordBatch is truncated`(@TempDir tempDir: Path) {
        val validBatch = TestLogFixtures.writeSingleMessageTopicLog(
            logDir = tempDir,
            topicName = "corrupted",
            partitionIndex = 0,
            messageValue = "first-ok",
        )
        val truncatedSecond = byteArrayOf(0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 1, (-12).toByte())
        val combined = validBatch + truncatedSecond
        Files.write(tempDir.resolve("corrupted-0/00000000000000000000.log"), combined)

        val store = PartitionLogStore(tempDir)
        assertThrows(IOException::class.java) {
            store.readRecordBatchesBytes("corrupted", 0)
        }
    }
}
