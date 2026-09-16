import java.io.DataInputStream
import java.net.InetSocketAddress
import java.net.ServerSocket
import java.net.Socket
import java.nio.ByteBuffer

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
     val client = server.accept()
     client.use { client ->
      val input = DataInputStream(client.getInputStream())
      val requestSize = input.readInt()
      input.skipNBytes(requestSize.toLong())

      val response = ByteBuffer.allocate(8)
       .putInt(0)
       .putResponseHeaderV0(7)
       .array()

      client.getOutputStream().apply {
       write(response)
       flush()
      }
     }
    }
}
