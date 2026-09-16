import java.io.DataInputStream
import java.net.InetSocketAddress
import java.net.ServerSocket
import java.nio.ByteBuffer

const val MAX_REQUEST_SIZE = 100 * 1024 * 1024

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

      val response = ByteBuffer.allocate(8)
       .putInt(0)
       .putResponseHeaderV0(header.correlationId)
       .array()

      client.getOutputStream().apply {
       write(response)
       flush()
      }
     }
    }
}
