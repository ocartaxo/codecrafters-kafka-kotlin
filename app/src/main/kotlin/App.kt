import java.io.DataInputStream
import java.io.EOFException
import java.io.IOException
import java.net.InetSocketAddress
import java.net.ServerSocket
import java.net.Socket
import java.nio.ByteBuffer
import java.util.UUID

const val MAX_REQUEST_SIZE = 64 * 1024
const val UNSUPPORTED_VERSION: Short = 35
const val UNKNOWN_TOPIC_OR_PARTITION: Short = 3

val NULL_TOPIC_ID: UUID = UUID(0L, 0L)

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
    ApiVersionRange(apiKey = ApiKeys.FETCH, minVersion = 0, maxVersion = 16),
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

fun ByteBuffer.putFetchResponse(header: RequestHeader): ByteBuffer = apply {
    val errorCode: Short =
        if (isSupported(header.apiKey, header.apiVersion)) 0 else UNSUPPORTED_VERSION

    putInt(0)                                   // reserva o message_size
    putResponseHeaderV1(header.correlationId)   // Fetch v16 é flexível: header v1

    putInt(0)                                   // throttle_time_ms
    putShort(errorCode)                         // error_code (nível superior)
    putInt(0)                                   // session_id
    putCompactArrayLength(0)                    // responses: vazio → 0x01
    putEmptyTagBuffer()

    putInt(0, position() - 4)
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

fun ByteBuffer.putUuid(value: UUID): ByteBuffer = apply {
    putLong(value.mostSignificantBits)
    putLong(value.leastSignificantBits)
}

fun ByteBuffer.putCompactInt32Array(values: List<Int>): ByteBuffer = apply {
    putCompactArrayLength(values.size)
    values.forEach { putInt(it) }
}

fun ByteBuffer.putPartitionMetadata(p: PartitionMetadata): ByteBuffer = apply {
    putShort(0)                        // error_code
    putInt(p.partitionIndex)
    putInt(p.leaderId)
    putInt(p.leaderEpoch)
    putCompactInt32Array(p.replicaNodes)
    putCompactInt32Array(p.isrNodes)
    putCompactArrayLength(0)           // eligible_leader_replicas
    putCompactArrayLength(0)           // last_known_elr
    putCompactArrayLength(0)           // offline_replicas
    putEmptyTagBuffer()
}

fun ByteBuffer.putDescribeTopicPartitionsResponse(
    header: RequestHeader,
    requested: List<String>,
    catalog: Map<String, TopicMetadata>,
): ByteBuffer = apply {
    val topicsInOrder = requested.sorted()      // ordem lexicográfica por nome

    putInt(0)
    putResponseHeaderV1(header.correlationId)

    putInt(0)                                   // throttle_time_ms
    putCompactArrayLength(topicsInOrder.size)
    topicsInOrder.forEach { name ->
        val topic = catalog[name]
        putShort(if (topic == null) UNKNOWN_TOPIC_OR_PARTITION else 0)
        putCompactString(name)
        putUuid(topic?.topicId ?: NULL_TOPIC_ID)
        put(0)
        putCompactArrayLength(topic?.partitions?.size ?: 0)
        topic?.partitions?.forEach { putPartitionMetadata(it) }
        putInt(0)
        putEmptyTagBuffer()
    }
    put(0xFF.toByte())
    putEmptyTagBuffer()

    putInt(0, position() - 4)
}

const val UNKNOWN_TOPIC_ID: Short = 100

fun ByteBuffer.putFetchResponse(header: RequestHeader, topicIds: List<UUID>): ByteBuffer = apply {
    putInt(0)                                   // reserva o message_size
    putResponseHeaderV1(header.correlationId)

    putInt(0)                                   // throttle_time_ms
    putShort(0)                                 // error_code (nível superior)
    putInt(0)                                   // session_id
    putCompactArrayLength(topicIds.size)
    topicIds.forEach { topicId ->
        putUuid(topicId)
        putCompactArrayLength(1)                // uma entrada de partição
        putInt(0)                               // partition_index
        putShort(UNKNOWN_TOPIC_ID)              // error_code = 100
        putLong(-1L)                            // high_watermark
        putLong(-1L)                            // last_stable_offset
        putLong(-1L)                            // log_start_offset
        putCompactArrayLength(0)                // aborted_transactions
        putInt(0)                               // preferred_read_replica
        putUnsignedVarint(0)                    // records = null
        putEmptyTagBuffer()                     // tag buffer da partição
        putEmptyTagBuffer()                     // tag buffer do tópico
    }
    putEmptyTagBuffer()                         // tag buffer do body

    putInt(0, position() - 4)
}

fun ByteBuffer.getFetchTopicIds(): List<UUID> {
    getInt()                             // max_wait_ms
    getInt()                             // min_bytes
    getInt()                             // max_bytes
    get()                                // isolation_level
    getInt()                             // session_id
    getInt()                             // session_epoch

    val count = getUnsignedVarint() - 1
    if (count <= 0) return emptyList()

    return List(count) {
        val topicId = getUuid()
        val partitionCount = getUnsignedVarint() - 1
        repeat(maxOf(partitionCount, 0)) {
            getInt()                     // partition
            getInt()                     // current_leader_epoch
            getLong()                    // fetch_offset
            getInt()                     // last_fetched_epoch
            getLong()                    // log_start_offset
            getInt()                     // partition_max_bytes
            skipTagBuffer()
        }
        skipTagBuffer()
        topicId
    }
}

fun handleClient(client: Socket, catalog: Map<String, TopicMetadata>) = client.use {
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
                ApiKeys.API_VERSIONS -> response.putApiVersionsResponse(header)
                ApiKeys.FETCH -> response.putFetchResponse(header, request.getFetchTopicIds())
                ApiKeys.DESCRIBE_TOPIC_PARTITIONS ->
                    response.putDescribeTopicPartitionsResponse(
                        header,
                        request.getDescribeTopicPartitions(),
                        catalog,
                    )
                else -> {
                    System.err.println("[$peer] unhandled api_key: ${header.apiKey}")
                    response.putApiVersionsResponse(header)
                }
            }

            output.write(response.array(), 0, response.position())
            output.flush()
        }
    } catch (e: IOException) {
        System.err.println("[$peer] I/O error: ${e.message}")
    } catch (e: RuntimeException) {
        System.err.println("[$peer] protocol error: $e")
    }
}

fun main() {
    System.err.println("Logs from your program will appear here!")

    val catalog = loadClusterMetadata()
    System.err.println("loaded ${catalog.size} topics: ${catalog.keys}")

    ServerSocket().apply {
        reuseAddress = true
        bind(InetSocketAddress(9092))
    }.use { server ->
        while (true) {
            val client = server.accept()
            Thread.ofVirtual().start { handleClient(client, catalog) }
        }
    }
}