import java.io.DataInputStream
import java.io.EOFException
import java.io.IOException
import java.net.InetSocketAddress
import java.net.ServerSocket
import java.net.Socket
import java.nio.ByteBuffer

const val MAX_REQUEST_SIZE = 64 * 1024
const val UNSUPPORTED_VERSION: Short = 35
const val UNKNOWN_TOPIC_OR_PARTITION: Short = 3

val NULL_TOPIC_ID = ByteArray(16)   // UUID 00000000-0000-0000-0000-000000000000

object ApiKeys {
    const val API_VERSIONS: Short = 18
    const val DESCRIBE_TOPIC_PARTITIONS: Short = 75
}

data class RequestHeader(
    val apiKey: Short,
    val apiVersion: Short,
    val correlationId: Int,
    val clientId: String?,
)

data class ApiVersionRange(
    val apiKey: Short,
    val minVersion: Short,
    val maxVersion: Short,
)

val SUPPORTED_APIS = listOf(
    ApiVersionRange(apiKey = ApiKeys.API_VERSIONS, minVersion = 0, maxVersion = 4),
    ApiVersionRange(apiKey = ApiKeys.DESCRIBE_TOPIC_PARTITIONS, minVersion = 0, maxVersion = 0),
)

fun isSupported(apiKey: Short, apiVersion: Short): Boolean =
    SUPPORTED_APIS.any { it.apiKey == apiKey && apiVersion in it.minVersion..it.maxVersion }

fun ByteBuffer.getUnsignedVarint(): Int {
    var result = 0
    var shift = 0
    while (true) {
        val b = get().toInt()
        result = result or ((b and 0x7F) shl shift)
        if (b and 0x80 == 0) return result
        shift += 7
        require(shift <= 28) { "malformed varint" }
    }
}

fun ByteBuffer.getNullableString(): String? {
    val len = getShort().toInt()
    if (len < 0) return null
    val bytes = ByteArray(len)
    get(bytes)
    return String(bytes, Charsets.UTF_8)
}

fun ByteBuffer.getCompactString(): String {
    val len = getUnsignedVarint() - 1
    require(len >= 0) { "null compact string" }
    val bytes = ByteArray(len)
    get(bytes)
    return String(bytes, Charsets.UTF_8)
}

fun ByteBuffer.skipTagBuffer() {
    repeat(getUnsignedVarint()) {
        getUnsignedVarint()                          // tag id
        position(position() + getUnsignedVarint())   // pula o valor
    }
}

fun ByteBuffer.getRequestHeader(): RequestHeader {
    val apiKey = getShort()
    val apiVersion = getShort()
    val correlationId = getInt()
    val clientId = getNullableString()
    skipTagBuffer()
    return RequestHeader(apiKey, apiVersion, correlationId, clientId)
}

fun ByteBuffer.getDescribeTopicPartitions(): List<String> {
    val count = getUnsignedVarint() - 1
    require(count >= 0) { "null topics array" }
    return List(count) {
        val name = getCompactString()
        skipTagBuffer()
        name
    }
    // response_partition_limit e cursor não são necessários nesta etapa
}

fun ByteBuffer.putUnsignedVarint(value: Int): ByteBuffer {
    var v = value
    while (v and 0x7F.inv() != 0) {
        put(((v and 0x7F) or 0x80).toByte())
        v = v ushr 7
    }
    return put(v.toByte())
}

fun ByteBuffer.putCompactArrayLength(size: Int): ByteBuffer = putUnsignedVarint(size + 1)

fun ByteBuffer.putEmptyTagBuffer(): ByteBuffer = putUnsignedVarint(0)

fun ByteBuffer.putCompactString(value: String): ByteBuffer = apply {
    val bytes = value.toByteArray(Charsets.UTF_8)
    putUnsignedVarint(bytes.size + 1)
    put(bytes)
}

fun ByteBuffer.putResponseHeaderV0(correlationId: Int): ByteBuffer =
    putInt(correlationId)

fun ByteBuffer.putResponseHeaderV1(correlationId: Int): ByteBuffer = apply {
    putInt(correlationId)
    putEmptyTagBuffer()
}

fun ByteBuffer.putApiVersionRange(range: ApiVersionRange): ByteBuffer = apply {
    putShort(range.apiKey)
    putShort(range.minVersion)
    putShort(range.maxVersion)
    putEmptyTagBuffer()
}

fun ByteBuffer.putApiVersionsResponse(header: RequestHeader): ByteBuffer = apply {
    val errorCode: Short =
        if (isSupported(header.apiKey, header.apiVersion)) 0 else UNSUPPORTED_VERSION

    putInt(0)                                   // reserva o message_size
    putResponseHeaderV0(header.correlationId)   // ApiVersions usa header v0

    putShort(errorCode)
    putCompactArrayLength(SUPPORTED_APIS.size)
    SUPPORTED_APIS.forEach { putApiVersionRange(it) }
    putInt(0)                                   // throttle_time_ms
    putEmptyTagBuffer()

    putInt(0, position() - 4)
}

fun ByteBuffer.putDescribeTopicPartitionsResponse(
    header: RequestHeader,
    topics: List<String>,
): ByteBuffer = apply {
    putInt(0)                                   // reserva o message_size
    putResponseHeaderV1(header.correlationId)   // header v1: com TAG_BUFFER

    putInt(0)                                   // throttle_time_ms
    putCompactArrayLength(topics.size)
    topics.forEach { name ->
        putShort(UNKNOWN_TOPIC_OR_PARTITION)
        putCompactString(name)
        put(NULL_TOPIC_ID)                      // topic_id: 16 bytes zerados
        put(0)                                  // is_internal = false
        putCompactArrayLength(0)                // partitions vazio → 0x01
        putInt(0)                               // topic_authorized_operations
        putEmptyTagBuffer()
    }
    put(0xFF.toByte())                          // next_cursor = null
    putEmptyTagBuffer()

    putInt(0, position() - 4)
}


fun handleClient(client: Socket) = client.use {
    val peer = client.remoteSocketAddress
    val input = DataInputStream(client.getInputStream().buffered())
    val output = client.getOutputStream()

    val requestBytes = ByteArray(MAX_REQUEST_SIZE)
    val response = ByteBuffer.allocate(4096)

    try {
        while (true) {
            val requestSize = try {
                input.readInt()
            } catch (e: EOFException) {
                System.err.println("[$peer] client closed the connection")
                break
            }
            require(requestSize in 8..MAX_REQUEST_SIZE) { "invalid message_size: $requestSize" }

            input.readFully(requestBytes, 0, requestSize)
            val request = ByteBuffer.wrap(requestBytes, 0, requestSize)
            val header = request.getRequestHeader()
            System.err.println("[$peer] request: $header")

            response.clear()
            when (header.apiKey) {
                ApiKeys.DESCRIBE_TOPIC_PARTITIONS ->
                    response.putDescribeTopicPartitionsResponse(
                        header,
                        request.getDescribeTopicPartitions(),
                    )
                else ->
                    response.putApiVersionsResponse(header)
            }

            output.write(response.array(), 0, response.position())
            output.flush()
        }
    } catch (e: IOException) {
        System.err.println("[$peer] I/O error: ${e.message}")
    } catch (e: IllegalArgumentException) {
        System.err.println("[$peer] protocol error: ${e.message}")
    }
}


fun main() {
    System.err.println("Logs from your program will appear here!")

    ServerSocket().apply {
        reuseAddress = true
        bind(InetSocketAddress(9092))
    }.use { server ->
        while (true) {
            val client = server.accept()
            Thread.ofVirtual().start { handleClient(client) }
        }
    }
}