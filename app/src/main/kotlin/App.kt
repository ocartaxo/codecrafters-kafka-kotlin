import java.io.DataInputStream
import java.net.InetSocketAddress
import java.net.ServerSocket
import java.nio.ByteBuffer

const val MAX_REQUEST_SIZE = 100 * 1024 * 1024
const val UNSUPPORTED_VERSION: Short = 35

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
    ApiVersionRange(apiKey = 18, minVersion = 0, maxVersion = 4),  // ApiVersions
)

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

fun main() {
    System.err.println("Logs from your program will appear here!")

    ServerSocket().apply {
        reuseAddress = true
        bind(InetSocketAddress(9092))
    }.use { server ->
        server.accept().use { client ->
            val input = DataInputStream(client.getInputStream().buffered())

            val requestSize = input.readInt()
            require(requestSize in 8..MAX_REQUEST_SIZE) { "invalid message_size: $requestSize" }

            val payload = ByteArray(requestSize)
            input.readFully(payload)

            val header = ByteBuffer.wrap(payload).getRequestHeader()
            System.err.println("request: $header")

            val errorCode: Short =
                if (header.apiVersion.toInt() in 0..4) 0 else UNSUPPORTED_VERSION

            val buffer = ByteBuffer.allocate(256)
            buffer.putInt(0)
            buffer.putResponseHeaderV0(header.correlationId)

            buffer.putShort(errorCode)
            buffer.putCompactArrayLength(SUPPORTED_APIS.size)
            SUPPORTED_APIS.forEach { buffer.putApiVersionRange(it) }
            buffer.putInt(0)                        // throttle_time_ms
            buffer.putEmptyTagBuffer()

            buffer.putInt(0, buffer.position() - 4)

            client.getOutputStream().apply {
                write(buffer.array(), 0, buffer.position())
                flush()
            }
        }
    }
}