import java.io.DataInputStream
import java.net.InetSocketAddress
import java.net.ServerSocket
import java.nio.ByteBuffer

const val MAX_REQUEST_SIZE = 100 * 1024 * 1024
const val UNSUPPORTED_VERSION: Short = 35

data class RequestHeader(
  val apiKey: Short,
 val apiVersion: Short,
 val correlationId: Int
)

fun ByteBuffer.getRequestHeader(): RequestHeader =
     RequestHeader(
      apiKey = getShort(),
      apiVersion = getShort(),
      correlationId = getInt()
     )

fun ByteBuffer.putResponseHeaderV0(correlationId: Int): ByteBuffer =
 putInt(correlationId)

fun main(args: Array<String>) {
    // You can use print statements as follows for debugging, they'll be visible when running tests.
    System.err.println("Logs from your program will appear here!")

     val serverSocket = ServerSocket().apply {
      reuseAddress = true
      bind(InetSocketAddress(9092))
     }
    serverSocket.use { server ->
      server.accept().use { client ->
      val input = DataInputStream(client.getInputStream().buffered())
      val requestSize = input.readInt()
      require(requestSize in 8..MAX_REQUEST_SIZE) { "invalid message_size: $requestSize" }

      val payload = ByteArray(requestSize)
      input.readFully(payload)
      val header = ByteBuffer.wrap(payload).getRequestHeader()

      System.err.println("request: $header")

      val errorCode: Short =
          if (header.apiVersion.toInt() in 0..4) 0 else UNSUPPORTED_VERSION

      val buffer = ByteBuffer.allocate(256)
      buffer.putInt(0)                                  // reserva o message_size
      buffer.putResponseHeaderV0(header.correlationId)  // header v0
      buffer.putShort(errorCode)                        // body
      buffer.putInt(0, buffer.position() - 4)           // backfill do tamanho real

      client.getOutputStream().apply {
          write(buffer.array(), 0, buffer.position())
          flush()
      }
     }
    }
}
