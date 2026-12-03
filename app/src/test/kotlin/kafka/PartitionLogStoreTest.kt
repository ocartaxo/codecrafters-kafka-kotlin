package kafka

import kafka.protocol.KafkaWriter
import kafka.storage.PartitionLogStore
import org.junit.jupiter.api.Assertions.assertArrayEquals
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.io.IOException
import java.nio.file.Files
import java.nio.file.Path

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
    fun `rejects path traversal and invalid topic or partition identifiers`(@TempDir tempDir: Path) {
        val store = PartitionLogStore(tempDir)

        assertThrows(IllegalArgumentException::class.java) {
            store.readRecordBatchesBytes("../etc/passwd", 0)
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
        // Append a second truncated batch header claiming 500 bytes
        val truncatedSecond = byteArrayOf(0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 1, (-12).toByte())
        val combined = validBatch + truncatedSecond
        Files.write(tempDir.resolve("corrupted-0/00000000000000000000.log"), combined)

        val store = PartitionLogStore(tempDir)
        assertThrows(IOException::class.java) {
            store.readRecordBatchesBytes("corrupted", 0)
        }
    }
}
