import java.io.DataInputStream
import java.io.EOFException
import java.io.IOException
import java.net.InetSocketAddress
import java.net.ServerSocket
import java.net.Socket
import java.nio.ByteBuffer

const val MAX_REQUEST_SIZE = 64 * 1024
const val UNSUPPORTED_VERSION: Short = 35

object ApiKeys {
    const val API_VERSIONS: Short = 18
    const val DESCRIBE_TOPIC_PARTITIONS: Short = 75
}

data class RequestHeader(
    val apiKey: Short,
    val apiVersion: Short,
    val correlationId: Int,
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

fun ByteBuffer.getRequestHeader(): RequestHeader =
    RequestHeader(
        apiKey = getShort(),
        apiVersion = getShort(),
        correlationId = getInt(),
    )

fun ByteBuffer.putResponseHeaderV0(correlationId: Int): ByteBuffer =
    putInt(correlationId)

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
    putResponseHeaderV0(header.correlationId)

    putShort(errorCode)
    putCompactArrayLength(SUPPORTED_APIS.size)
    SUPPORTED_APIS.forEach { putApiVersionRange(it) }
    putInt(0)                                   // throttle_time_ms
    putEmptyTagBuffer()

    putInt(0, position() - 4)                   // message_size real
}

fun handleClient(client: Socket) = client.use {
    val peer = client.remoteSocketAddress
    val input = DataInputStream(client.getInputStream().buffered())
    val output = client.getOutputStream()

    // Buffers por conexão: nunca compartilhados entre threads
    val requestBytes = ByteArray(MAX_REQUEST_SIZE)
    val response = ByteBuffer.allocate(1024)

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
            val header = ByteBuffer.wrap(requestBytes, 0, requestSize).getRequestHeader()
            System.err.println("[$peer] request: $header")

            response.clear()
            response.putApiVersionsResponse(header)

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