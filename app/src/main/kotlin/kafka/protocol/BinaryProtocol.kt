package kafka.protocol

import java.io.ByteArrayOutputStream
import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.util.UUID

class ProtocolException(message: String, cause: Throwable? = null) : IllegalArgumentException(message, cause)

class KafkaReader private constructor(
    private val buffer: ByteBuffer,
) {
    constructor(bytes: ByteArray, offset: Int = 0, length: Int = bytes.size - offset) : this(
        ByteBuffer.wrap(bytes, offset, length).slice().order(ByteOrder.BIG_ENDIAN),
    )

    val remaining: Int
        get() = buffer.remaining()

    private fun ensureRemaining(count: Int, fieldDescription: String) {
        if (count < 0 || count > buffer.remaining()) {
            throw ProtocolException(
                "Insufficient bytes for $fieldDescription: required=$count, remaining=${buffer.remaining()}",
            )
        }
    }

    fun readInt8(): Byte {
        ensureRemaining(Byte.SIZE_BYTES, "INT8")
        return buffer.get()
    }

    fun readBoolean(): Boolean = readInt8().toInt() != 0

    fun readInt16(): Short {
        ensureRemaining(Short.SIZE_BYTES, "INT16")
        return buffer.short
    }

    fun readInt32(): Int {
        ensureRemaining(Int.SIZE_BYTES, "INT32")
        return buffer.int
    }

    fun readInt64(): Long {
        ensureRemaining(Long.SIZE_BYTES, "INT64")
        return buffer.long
    }

    fun readUuid(): UUID {
        ensureRemaining(16, "UUID")
        return UUID(buffer.long, buffer.long)
    }

    fun readUnsignedVarint(): Int {
        var value = 0
        var shift = 0
        while (true) {
            val byteVal = readInt8().toInt() and 0xFF
            if (shift == 28 && (byteVal and 0xF0) != 0) {
                throw ProtocolException("Unsigned varint overflow")
            }
            value = value or ((byteVal and 0x7F) shl shift)
            if ((byteVal and 0x80) == 0) {
                return value
            }
            shift += 7
            if (shift > 28) {
                throw ProtocolException("Malformed unsigned varint (exceeds 5 bytes)")
            }
        }
    }

    fun readVarint(): Int {
        val raw = readUnsignedVarint()
        return (raw ushr 1) xor -(raw and 1)
    }

    fun readVarlong(): Long {
        var raw = 0L
        var shift = 0
        while (true) {
            val byteVal = readInt8().toInt() and 0xFF
            if (shift == 63 && byteVal > 1) {
                throw ProtocolException("Varlong overflow")
            }
            raw = raw or ((byteVal and 0x7F).toLong() shl shift)
            if ((byteVal and 0x80) == 0) {
                break
            }
            shift += 7
            if (shift > 63) {
                throw ProtocolException("Malformed varlong (exceeds 10 bytes)")
            }
        }
        return (raw ushr 1) xor -(raw and 1L)
    }

    fun readNullableString(): String? {
        val length = readInt16().toInt()
        if (length == -1) return null
        if (length < -1) {
            throw ProtocolException("Invalid NULLABLE_STRING length: $length")
        }
        return String(readBytes(length, "NULLABLE_STRING"), Charsets.UTF_8)
    }

    fun readCompactString(): String {
        val rawLength = readUnsignedVarint()
        if (rawLength == 0) {
            throw ProtocolException("Unexpected null in non-nullable COMPACT_STRING")
        }
        val length = rawLength - 1
        return String(readBytes(length, "COMPACT_STRING"), Charsets.UTF_8)
    }

    fun readCompactNullableString(): String? {
        val rawLength = readUnsignedVarint()
        if (rawLength == 0) return null
        val length = rawLength - 1
        return String(readBytes(length, "COMPACT_NULLABLE_STRING"), Charsets.UTF_8)
    }

    fun readCompactNullableBytes(): ByteArray? {
        val rawLength = readUnsignedVarint()
        if (rawLength == 0) return null
        val length = rawLength - 1
        return readBytes(length, "COMPACT_NULLABLE_BYTES")
    }

    fun <T> readCompactArray(elementReader: (KafkaReader) -> T): List<T> {
        val rawCount = readUnsignedVarint()
        if (rawCount == 0) {
            throw ProtocolException("Unexpected null in non-nullable COMPACT_ARRAY")
        }
        val count = rawCount - 1
        if (count == 0) return emptyList()
        ensureRemaining(count, "COMPACT_ARRAY element count")
        return List(count) { elementReader(this) }
    }

    fun <T> readCompactNullableArray(elementReader: (KafkaReader) -> T): List<T>? {
        val rawCount = readUnsignedVarint()
        if (rawCount == 0) return null
        val count = rawCount - 1
        if (count == 0) return emptyList()
        ensureRemaining(count, "COMPACT_NULLABLE_ARRAY element count")
        return List(count) { elementReader(this) }
    }

    fun readBytes(length: Int, fieldDescription: String = "BYTES"): ByteArray {
        ensureRemaining(length, fieldDescription)
        val bytes = ByteArray(length)
        buffer.get(bytes)
        return bytes
    }

    fun skipBytes(count: Int, fieldDescription: String = "skipBytes") {
        ensureRemaining(count, fieldDescription)
        buffer.position(buffer.position() + count)
    }

    fun skipTagBuffer() {
        val tagCount = readUnsignedVarint()
        if (tagCount == 0) return
        ensureRemaining(tagCount * 2, "TAG_BUFFER count")
        repeat(tagCount) {
            readUnsignedVarint() // tag id
            val size = readUnsignedVarint()
            skipBytes(size, "TAG_BUFFER value")
        }
    }

    fun slice(length: Int, fieldDescription: String = "slice"): KafkaReader {
        ensureRemaining(length, fieldDescription)
        val subBuffer = buffer.slice(buffer.position(), length).order(ByteOrder.BIG_ENDIAN)
        buffer.position(buffer.position() + length)
        return KafkaReader(subBuffer)
    }
}

class KafkaWriter(initialCapacity: Int = 256) {
    private val out = ByteArrayOutputStream(initialCapacity)

    val size: Int
        get() = out.size()

    fun writeInt8(value: Byte): KafkaWriter = apply {
        out.write(value.toInt() and 0xFF)
    }

    fun writeInt8(value: Int): KafkaWriter = apply {
        out.write(value and 0xFF)
    }

    fun writeBoolean(value: Boolean): KafkaWriter = writeInt8(if (value) 1 else 0)

    fun writeInt16(value: Short): KafkaWriter = apply {
        val v = value.toInt()
        out.write((v ushr 8) and 0xFF)
        out.write(v and 0xFF)
    }

    fun writeInt32(value: Int): KafkaWriter = apply {
        out.write((value ushr 24) and 0xFF)
        out.write((value ushr 16) and 0xFF)
        out.write((value ushr 8) and 0xFF)
        out.write(value and 0xFF)
    }

    fun writeInt64(value: Long): KafkaWriter = apply {
        writeInt32((value ushr 32).toInt())
        writeInt32(value.toInt())
    }

    fun writeUuid(value: UUID): KafkaWriter = apply {
        writeInt64(value.mostSignificantBits)
        writeInt64(value.leastSignificantBits)
    }

    fun writeUnsignedVarint(value: Int): KafkaWriter = apply {
        require(value >= 0) { "Unsigned varint cannot be negative: $value" }
        var v = value
        while ((v and 0x7F.inv()) != 0) {
            out.write((v and 0x7F) or 0x80)
            v = v ushr 7
        }
        out.write(v)
    }

    fun writeCompactString(value: String): KafkaWriter = apply {
        val bytes = value.toByteArray(Charsets.UTF_8)
        writeUnsignedVarint(bytes.size + 1)
        out.writeBytes(bytes)
    }

    fun writeCompactNullableString(value: String?): KafkaWriter = apply {
        if (value == null) {
            writeUnsignedVarint(0)
        } else {
            writeCompactString(value)
        }
    }

    fun <T> writeCompactArray(
        elements: List<T>,
        elementWriter: KafkaWriter.(T) -> Unit,
    ): KafkaWriter = apply {
        writeUnsignedVarint(elements.size + 1)
        elements.forEach { elementWriter(it) }
    }

    fun writeCompactRecords(recordsBytes: ByteArray?): KafkaWriter = apply {
        if (recordsBytes == null) {
            writeUnsignedVarint(0)
        } else {
            writeUnsignedVarint(recordsBytes.size + 1)
            out.writeBytes(recordsBytes)
        }
    }

    fun writeRawBytes(bytes: ByteArray): KafkaWriter = apply {
        out.writeBytes(bytes)
    }

    fun writeEmptyTagBuffer(): KafkaWriter = writeUnsignedVarint(0)

    fun toByteArray(): ByteArray = out.toByteArray()

    fun toFramedMessage(): ByteArray {
        val payload = out.toByteArray()
        return ByteBuffer.allocate(Int.SIZE_BYTES + payload.size)
            .order(ByteOrder.BIG_ENDIAN)
            .putInt(payload.size)
            .put(payload)
            .array()
    }
}
