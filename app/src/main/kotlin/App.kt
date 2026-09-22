fun handleClient(client: Socket) = client.use {
    val peer = client.remoteSocketAddress
    val input = DataInputStream(client.getInputStream().buffered())
    val output = client.getOutputStream()

    // Buffers por conexão: nunca compartilhados entre threads
    val requestBytes = ByteArray(MAX_REQUEST_SIZE)
    val response = ByteBuffer.allocate(1024)

    try {
        while (true) {
            val requestSize = try {
                input.readInt()
            } catch (e: EOFException) {
                System.err.println("[$peer] client closed the connection")
                break
            }
            require(requestSize in 8..MAX_REQUEST_SIZE) { "invalid message_size: $requestSize" }

            input.readFully(requestBytes, 0, requestSize)
            val header = ByteBuffer.wrap(requestBytes, 0, requestSize).getRequestHeader()
            System.err.println("[$peer] request: $header")

            response.clear()
            response.putApiVersionsResponse(header)

            output.write(response.array(), 0, response.position())
            output.flush()
        }
    } catch (e: IOException) {
        System.err.println("[$peer] I/O error: ${e.message}")
    } catch (e: IllegalArgumentException) {
        System.err.println("[$peer] protocol error: ${e.message}")
    }
}