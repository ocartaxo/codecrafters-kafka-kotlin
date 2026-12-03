package kafka.broker

import kafka.api.ApiVersionsApi
import kafka.api.DescribeTopicPartitionsApi
import kafka.api.FetchApi
import kafka.metadata.ClusterMetadataRepository
import kafka.protocol.ApiKey
import kafka.protocol.KafkaReader
import kafka.protocol.readRequestHeaderV2

class RequestRouter(
    private val metadataRepository: ClusterMetadataRepository,
) {
    fun route(requestPayload: ByteArray): ByteArray {
        val reader = KafkaReader(requestPayload)
        val header = reader.readRequestHeaderV2()

        return when (ApiKey.fromCode(header.apiKeyCode)) {
            ApiKey.API_VERSIONS -> ApiVersionsApi.handle(header)
            ApiKey.DESCRIBE_TOPIC_PARTITIONS ->
                DescribeTopicPartitionsApi.handle(header, reader, metadataRepository.load())
            ApiKey.FETCH ->
                FetchApi.handle(header, reader, metadataRepository.load())
            null -> ApiVersionsApi.handle(header)
        }
    }
}
