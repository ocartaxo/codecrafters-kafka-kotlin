package kafka.config

import java.nio.file.Files
import java.nio.file.Path
import java.util.Properties

data class BrokerConfig(
    val port: Int = DEFAULT_PORT,
    val logDir: Path = DEFAULT_LOG_DIR,
) {
    init {
        require(port in 0..65535) { "Invalid TCP port: $port" }
    }

    val normalizedLogDir: Path = logDir.toAbsolutePath().normalize()

    companion object {
        const val DEFAULT_PORT: Int = 9092
        val DEFAULT_LOG_DIR: Path = Path.of("/tmp/kraft-combined-logs")

        fun fromArgs(args: Array<String>): BrokerConfig {
            val propertiesArg = args.firstOrNull()?.takeIf { it.isNotBlank() } ?: return BrokerConfig()
            val propertiesPath = Path.of(propertiesArg).toAbsolutePath().normalize()
            if (!Files.isRegularFile(propertiesPath)) {
                System.err.println("Properties file not found at $propertiesPath; using default logDir=$DEFAULT_LOG_DIR")
                return BrokerConfig()
            }

            val properties = Properties()
            Files.newBufferedReader(propertiesPath).use { reader ->
                properties.load(reader)
            }

            val configuredLogDir = properties.getProperty("log.dirs")
                ?.split(',')
                ?.map { it.trim() }
                ?.firstOrNull { it.isNotEmpty() }
                ?.let { Path.of(it) }
                ?: DEFAULT_LOG_DIR

            return BrokerConfig(logDir = configuredLogDir)
        }
    }
}
