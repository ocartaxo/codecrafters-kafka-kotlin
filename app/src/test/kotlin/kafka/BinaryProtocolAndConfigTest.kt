package kafka

import kafka.config.BrokerConfig
import kafka.metadata.ClusterMetadataRepository
import kafka.protocol.KafkaReader
import kafka.protocol.KafkaWriter
import kafka.protocol.ProtocolException
import org.junit.jupiter.api.Assertions.assertArrayEquals
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Files
import java.nio.file.Path
import java.util.UUID

class BinaryProtocolAndConfigTest {

    @Test
    fun `round-trips primitive and compact Kafka wire types`() {
        val id = UUID.randomUUID()
        val rawRecords = byteArrayOf(0x01, 0x02, 0x03, 0x04)

        val bytes = KafkaWriter()
            .writeInt8(-5)
            .writeBoolean(true)
            .writeInt16(12345)
            .writeInt32(0x12345678)
            .writeInt64(0x0102030405060708L)
            .writeUuid(id)
            .writeUnsignedVarint(300)
            .writeCompactString("hello-kafka")
            .writeCompactNullableString(null)
            .writeCompactArray(listOf(10, 20, 30)) { writeInt32(it) }
            .writeCompactRecords(rawRecords)
            .writeCompactRecords(null)
            .writeEmptyTagBuffer()
            .toByteArray()

        val reader = KafkaReader(bytes)
        assertEquals((-5).toByte(), reader.readInt8())
        assertEquals(true, reader.readBoolean())
        assertEquals(12345.toShort(), reader.readInt16())
        assertEquals(0x12345678, reader.readInt32())
        assertEquals(0x0102030405060708L, reader.readInt64())
        assertEquals(id, reader.readUuid())
        assertEquals(300, reader.readUnsignedVarint())
        assertEquals("hello-kafka", reader.readCompactString())
        assertNull(reader.readCompactNullableString())
        assertEquals(listOf(10, 20, 30), reader.readCompactArray { it.readInt32() })
        assertArrayEquals(rawRecords, reader.readCompactNullableBytes())
        assertNull(reader.readCompactNullableBytes())
        reader.skipTagBuffer()
        assertEquals(0, reader.remaining)
    }

    @Test
    fun `rejects truncated and malformed compact lengths without BufferUnderflowException`() {
        // Claims a compact string of 50 bytes, but has 2 bytes remaining
        val malformed = KafkaWriter().writeUnsignedVarint(51).writeInt16(0).toByteArray()
        assertThrows(ProtocolException::class.java) {
            KafkaReader(malformed).readCompactString()
        }

        // Null in non-nullable COMPACT_ARRAY
        val nullArray = byteArrayOf(0x00)
        assertThrows(ProtocolException::class.java) {
            KafkaReader(nullArray).readCompactArray { it.readInt32() }
        }
    }

    @Test
    fun `BrokerConfig reads log_dirs from server properties and falls back safely`(@TempDir tempDir: Path) {
        val customLogDir = tempDir.resolve("custom-kraft-logs")
        val propsFile = tempDir.resolve("server.properties")
        Files.writeString(propsFile, "broker.id=1\nlog.dirs=${customLogDir}\n")

        val fromProps = BrokerConfig.fromArgs(arrayOf(propsFile.toString()))
        assertEquals(customLogDir.toAbsolutePath().normalize(), fromProps.normalizedLogDir)
        assertEquals(9092, fromProps.port)

        val defaultConfig = BrokerConfig.fromArgs(emptyArray())
        assertEquals(BrokerConfig.DEFAULT_LOG_DIR, defaultConfig.normalizedLogDir)

        val missingFileConfig = BrokerConfig.fromArgs(arrayOf(tempDir.resolve("missing.properties").toString()))
        assertEquals(BrokerConfig.DEFAULT_LOG_DIR, missingFileConfig.normalizedLogDir)
    }

    @Test
    fun `ClusterMetadataRepository loads topics and partitions from __cluster_metadata log`(@TempDir tempDir: Path) {
        val alphaId = UUID.fromString("11111111-2222-3333-4444-555555555555")
        val betaId = UUID.fromString("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee")

        TestLogFixtures.writeClusterMetadataLog(
            logDir = tempDir,
            topics = listOf(
                TestLogFixtures.TopicSpec(name = "alpha", topicId = alphaId, partitionIndices = listOf(1, 0)),
                TestLogFixtures.TopicSpec(name = "beta", topicId = betaId, partitionIndices = listOf(0)),
            ),
        )

        val repository = ClusterMetadataRepository(tempDir)
        val metadata = repository.load()

        assertEquals(2, metadata.topicCount)
        val alpha = metadata.findById(alphaId)
        assertEquals("alpha", alpha?.name)
        assertEquals(listOf(0, 1), alpha?.partitions?.map { it.partitionIndex })

        val beta = metadata.findByName("beta")
        assertEquals(betaId, beta?.topicId)
        assertEquals(listOf(0), beta?.partitions?.map { it.partitionIndex })
    }
}
