package kafka.protocol

data class RequestHeader(
    val apiKeyCode: Short,
    val apiVersion: Short,
    val correlationId: Int,
    val clientId: String?,
)

fun KafkaReader.readRequestHeaderV2(): RequestHeader {
    val apiKeyCode = readInt16()
    val apiVersion = readInt16()
    val correlationId = readInt32()
    val clientId = readNullableString()
    skipTagBuffer()
    return RequestHeader(
        apiKeyCode = apiKeyCode,
        apiVersion = apiVersion,
        correlationId = correlationId,
        clientId = clientId,
    )
}

fun KafkaWriter.writeResponseHeaderV0(correlationId: Int): KafkaWriter =
    writeInt32(correlationId)

fun KafkaWriter.writeResponseHeaderV1(correlationId: Int): KafkaWriter = apply {
    writeInt32(correlationId)
    writeEmptyTagBuffer()
}
