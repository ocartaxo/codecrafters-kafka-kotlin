package kafka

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

        assertEquals(0, store.readSingleBatchBytes("nonexistent-topic", 0).size)

        TestLogFixtures.writeEmptyTopicLog(tempDir, "empty-topic", 0)
        assertEquals(0, store.readSingleBatchBytes("empty-topic", 0).size)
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

        val actualBatch = store.readSingleBatchBytes("orders", 0)
        assertArrayEquals(expectedBatch, actualBatch)
    }

    @Test
    fun `rejects path traversal and invalid topic or partition identifiers`(@TempDir tempDir: Path) {
        val store = PartitionLogStore(tempDir)

        assertThrows(IllegalArgumentException::class.java) {
            store.readSingleBatchBytes("../etc/passwd", 0)
        }
        assertThrows(IllegalArgumentException::class.java) {
            store.readSingleBatchBytes("..", 0)
        }
        assertThrows(IllegalArgumentException::class.java) {
            store.readSingleBatchBytes("nested/topic", 0)
        }
        assertThrows(IllegalArgumentException::class.java) {
            store.readSingleBatchBytes("valid-topic", -1)
        }
    }

    @Test
    fun `throws IOException when on-disk RecordBatch is truncated`(@TempDir tempDir: Path) {
        val partitionDir = tempDir.resolve("corrupted-0")
        Files.createDirectories(partitionDir)
        // 8 bytes base_offset + 4 bytes batchLength claiming 500 bytes, but file ends right after
        val truncated = byteArrayOf(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, (-12).toByte())
        Files.write(partitionDir.resolve("00000000000000000000.log"), truncated)

        val store = PartitionLogStore(tempDir)
        assertThrows(IOException::class.java) {
            store.readSingleBatchBytes("corrupted", 0)
        }
    }
}
