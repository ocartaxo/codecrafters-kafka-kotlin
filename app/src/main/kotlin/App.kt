import kafka.broker.KafkaServer
import kafka.broker.RequestRouter
import kafka.config.BrokerConfig
import kafka.metadata.ClusterMetadataRepository

fun main(args: Array<String>) {
    val config = BrokerConfig.fromArgs(args)
    val metadataRepository = ClusterMetadataRepository(config.normalizedLogDir)
    val router = RequestRouter(metadataRepository)

    System.err.println(
        "Starting Kafka broker on port ${config.port} with logDir=${config.normalizedLogDir} " +
            "(initial topics=${metadataRepository.load().topicCount})",
    )

    KafkaServer(config, router).use { server ->
        server.acceptLoop()
    }
}
