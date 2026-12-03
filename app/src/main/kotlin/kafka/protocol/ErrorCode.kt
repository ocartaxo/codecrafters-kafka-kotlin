package kafka.protocol

enum class ErrorCode(val code: Short) {
    NONE(0),
    UNKNOWN_TOPIC_OR_PARTITION(3),
    UNSUPPORTED_VERSION(35),
    UNKNOWN_TOPIC_ID(100),
}
