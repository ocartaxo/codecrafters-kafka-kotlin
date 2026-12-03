package kafka.broker

import kafka.config.BrokerConfig
import kafka.protocol.ProtocolException
import java.io.BufferedInputStream
import java.io.BufferedOutputStream
import java.io.DataInputStream
import java.io.EOFException
import java.io.IOException
import java.net.InetSocketAddress
import java.net.ServerSocket
import java.net.Socket
import java.net.SocketException

class KafkaServer(
    private val config: BrokerConfig,
    private val router: RequestRouter,
) : AutoCloseable {
    private val serverSocket = ServerSocket().apply {
        reuseAddress = true
        bind(InetSocketAddress(config.port))
    }

    val boundPort: Int
        get() = serverSocket.localPort

    fun acceptLoop() {
        while (!serverSocket.isClosed) {
            val client = try {
                serverSocket.accept()
            } catch (_: SocketException) {
                if (serverSocket.isClosed) break else continue
            }
            Thread.ofVirtual().start { handleClient(client) }
        }
    }

    private fun handleClient(client: Socket) {
        client.use { socket ->
            val peer = socket.remoteSocketAddress
            val input = DataInputStream(BufferedInputStream(socket.getInputStream()))
            val output = BufferedOutputStream(socket.getOutputStream())

            try {
                while (true) {
                    val messageSize = try {
                        input.readInt()
                    } catch (_: EOFException) {
                        break
                    }

                    if (messageSize !in MIN_REQUEST_BYTES..MAX_REQUEST_BYTES) {
                        throw ProtocolException("Invalid message_size=$messageSize from $peer")
                    }

                    val payload = ByteArray(messageSize)
                    input.readFully(payload)

                    val responseFrame = router.route(payload)
                    output.write(responseFrame)
                    output.flush()
                }
            } catch (e: ProtocolException) {
                System.err.println("[$peer] protocol error: ${e.message}")
            } catch (e: IOException) {
                if (!serverSocket.isClosed) {
                    System.err.println("[$peer] I/O error: ${e.message}")
                }
            } catch (e: RuntimeException) {
                System.err.println("[$peer] unexpected error: $e")
            }
        }
    }

    override fun close() {
        serverSocket.close()
    }

    companion object {
        const val MIN_REQUEST_BYTES: Int = 8 // api_key(2) + api_version(2) + correlation_id(4)
        const val MAX_REQUEST_BYTES: Int = 4 * 1024 * 1024 // 4 MiB ceiling against allocation DoS
    }
}
