package kafka.api

import kafka.protocol.ApiKey
import kafka.protocol.ErrorCode
import kafka.protocol.KafkaWriter
import kafka.protocol.RequestHeader
import kafka.protocol.writeResponseHeaderV0

object ApiVersionsApi {
    fun handle(header: RequestHeader): ByteArray {
        val errorCode = if (ApiKey.API_VERSIONS.isVersionSupported(header.apiVersion)) {
            ErrorCode.NONE
        } else {
            ErrorCode.UNSUPPORTED_VERSION
        }

        return KafkaWriter()
            .writeResponseHeaderV0(header.correlationId)
            .writeInt16(errorCode.code)
            .writeCompactArray(ApiKey.entries) { api ->
                writeInt16(api.code)
                writeInt16(api.minVersion)
                writeInt16(api.maxVersion)
                writeEmptyTagBuffer()
            }
            .writeInt32(0) // throttle_time_ms
            .writeEmptyTagBuffer()
            .toFramedMessage()
    }
}
