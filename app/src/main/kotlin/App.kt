import kafka.broker.KafkaServer
import kafka.broker.RequestRouter
import kafka.config.BrokerConfig
import kafka.metadata.ClusterMetadataRepository
import kafka.storage.PartitionLogStore

fun main(args: Array<String>) {
    val config = BrokerConfig.fromArgs(args)
    val metadataRepository = ClusterMetadataRepository(config.normalizedLogDir)
    val partitionLogStore = PartitionLogStore(config.normalizedLogDir)
    val router = RequestRouter(metadataRepository, partitionLogStore)

    System.err.println(
        "Starting Kafka broker on port ${config.port} with logDir=${config.normalizedLogDir} " +
            "(initial topics=${metadataRepository.load().topicCount})",
    )

    KafkaServer(config, router).use { server ->
        server.acceptLoop()
    }
}
