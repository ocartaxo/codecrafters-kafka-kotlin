package kafka.protocol

enum class ApiKey(
    val code: Short,
    val minVersion: Short,
    val maxVersion: Short,
) {
    FETCH(code = 1, minVersion = 0, maxVersion = 16),
    API_VERSIONS(code = 18, minVersion = 0, maxVersion = 4),
    DESCRIBE_TOPIC_PARTITIONS(code = 75, minVersion = 0, maxVersion = 0),
    ;

    fun isVersionSupported(version: Short): Boolean = version in minVersion..maxVersion

    companion object {
        fun fromCode(code: Short): ApiKey? = entries.firstOrNull { it.code == code }
    }
}
