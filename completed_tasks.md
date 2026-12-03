# Bind to a port

## Your task

Kafka brokers communicate over TCP, a protocol that enables reliable data exchange between clients and servers. In this stage, you’ll implement a TCP server that listens on port 9092, just like the real Kafka.

# Send Correlation ID

## Your task

In this stage, you'll send a response with a correlation ID.

### The Kafka Wire Protocol

Kafka brokers communicate with clients through the Kafka wire protocol. The protocol uses a request-response model: the client sends a request message, and the broker replies with a response message.

A Kafka message consists of three parts:

1. message_size
2. Header
3. Body

For this stage, you can ignore the body and just focus on message_size and the header. You'll learn about response bodies in a later stage.

The message_size Field

The message_size field is a 32-bit signed integer that specifies the size of the header and body in bytes.

All integers in the Kafka protocol are in big-endian byte order. For example, a message_size of 2 looks like this:

```
00 00 00 02  // message_size: 2
```

For this stage, you only need to ensure that your message_size field is 4 bytes long. You'll implement the correct message_size values in a later stage.

Response Header v0

Kafka has multiple header versions. In this stage, you will use response header v0, which is the simplest version.

Response header v0 contains a single field: correlation_id. This field lets clients match responses to their original requests.

The correlation_id field is also a 32-bit signed integer. For this stage, your program must respond with a hard-coded correlation_id of 7.

Putting it all together, your complete response should be 8 bytes long: 4 bytes for message_size and 4 bytes for the header (correlation_id).

```
00 00 00 00  // message_size:   0 (any value works for this stage)
00 00 00 07  // correlation_id: 7
```

## Test

The tester will execute your program like this:

```bash
$ ./your_program.sh
```

It will then connect to your broker on port 9092 and send a request:

```bash
$ echo -n "Placeholder request" | nc -v localhost 9092 | hexdump -C
```

Your broker must send a response with this structure:

```bash
00 00 00 00  // message_size:   0 (any value works for this stage)
00 00 00 07  // correlation_id: 7
```

The tester will verify that:

- Your response is 8 bytes total (4 for message_size, 4 for correlation_id).
- The correlation_id field contains the value 7.

## Notes

- For this stage, you don't need to parse the request. You'll learn about request parsing in a later stage.
- All integers are in big-endian order.

# Parse a Correlation ID

## Your task

In this stage, you'll replace the hardcoded correlation ID with the actual correlation ID from the request.

### Kafka Message Structure

As a recap, Kafka request and response messages have the following format:

- message_size: The size of the header and body
- Header: Contains metadata about the request
- Body: Contains the actual request data

In a previous stage, you sent a response with a hardcoded correlation_id. Now you'll extract the actual correlation_id from the incoming request header and echo it back.

### Parsing the Request Header

To extract the correlation_id, you need to parse the request header. For this stage, you'll work with request header v2.

Here’s what the structure looks like:

| Field | Data type | Size (bytes) | Description |
| :--- | :--- | :--- | :--- |
| `request_api_key` | `INT16` | 2 | The API key for the request |
| `request_api_version` | `INT16` | 2 | The version of the API for the request |
| `correlation_id` | `INT32` | 4 | A unique identifier for the request |
| `client_id` | `NULLABLE_STRING` | Variable | The client ID for the request |
| `TAG_BUFFER` | `TAGGED_FIELDS` | Variable | Optional tagged fields |

To learn more about the different data types, see Protocol Primitive Types.

To get the correlation_id field, you need to find its offset in the request message. Here's an example request showing where each field is located:

```bash
00 00 00 23  // message_size:        35
00 12        // request_api_key:     18
00 04        // request_api_version: 4
6f 7f c6 61  // correlation_id:      1870644833
```

Your response will use the same structure from the previous stage:


```bash
00 00 00 00  // message_size:   0 (any value works for this stage)
6f 7f c6 61  // correlation_id: 1870644833 (extracted from request)
```

## Tests

The tester will execute your program like this:

```bash
$ ./your_program.sh
```

It will then connect to your broker on port 9092 and send a request with a request header v2:

```bash
$ echo -n "00000023001200046f7fc66100096b61666b612d636c69000a6b61666b612d636c6904302e3100" | xxd -r -p | nc localhost 9092 | hexdump -C
```
Your broker must extract the correlation ID from the request and echo it back:

```
00 00 00 00  // message_size:   0 (any value works for this stage)
6f 7f c6 61  // correlation_id: 1870644833
```

## Notes

- For this stage, you don't need to worry about what the request is asking for. You'll handle that at a later stage.

- For this stage, the tester will only assert that your message_size field is 4 bytes long—it won't check the value. You'll implement correct message_size values in a later stage.

- The request header version and response header version are unrelated to each other and do not have to match.

# Parse API Version

## Your Task

In this stage, you'll parse the request_api_version field in the request header and respond with an error code if the version is invalid.

### Kafka APIs

Every Kafka request is an API call. The Kafka protocol defines over 70 different APIs, each serving a different purpose. Here are some examples:

- Produce: Writes events to partitions.
- CreateTopics: Creates new topics.
- ApiVersions: Returns the broker's supported API versions.

A Kafka request specifies the API it's calling using the request_api_key header field.

### Message Body

As a recap, Kafka requests and responses have the following format:

    1. message_size
    2. Header
    3. Body

So far, you've only worked with message_size and the header. Now you'll start working with the message body.

Each API defines the schemas for its request and response bodies.

For example, the Produce API request body contains fields like:

     - The name of the topic to write to.
     - The key of the partition to write to.
     - The event data to write.

The `Produce` response body contains response codes indicating whether each write succeeded.

### API Versioning

Each API supports multiple versions to allow schemas to evolve over time. Here's how API versioning works:

    - Requests use the request_api_version header field to specify which version they're using.
    - Responses use the same version as the request when that version is supported. For example, a Produce Request (Version: 3) should receive a Produce Response (Version: 3) back.
    - Each API's version history is independent. Produce (Version: 10) is unrelated to Fetch (Version: 10).

### The `ApiVersions` API

The ApiVersions API returns the broker's supported API versions. For example, it might indicate that the broker supports Produce versions 5-11, Fetch versions 0-3, and so on.

In this stage, you'll begin adding support for ApiVersions version 4. For now, you only need to add support for the error_code field. You'll implement the other fields in later stages.

### The `error_code` Field

The `ApiVersions` response body begins with a 16-bit signed integer called the error_code. This field indicates if an error occurred with the request. It's set to 0 if there was no error. For all possible error codes, see the error codes chart.

For this stage, you only need to handle error code 35 (UNSUPPORTED_VERSION). This error occurs when the client requests a version of ApiVersions that the broker doesn't support. You can assume your broker supports versions 0-4.

## Tests

The tester will execute your program like this:

```bash
$ ./your_program.sh
```

It will then connect to your broker on port 9092 and send an ApiVersions request with an unsupported version:

```bash
$ echo -n "000000230012674a4f74d28b00096b61666b612d636c69000a6b61666b612d636c6904302e3100" | xxd -r -p | nc localhost 9092 | hexdump -C
```

Here's what the request looks like:

```bash
00 00 00 23  // message_size:        35
00 12        // request_api_key:     18
67 4a        // request_api_version: 26442
4f 74 d2 8b  // correlation_id:      1333056139
```

Your broker must respond with an ApiVersions version 4 response containing the error_code field set to 35:

```bash
00 00 00 00  // message_size:   0 (any value works)
4f 74 d2 8b  // correlation_id: 1333056139
00 23        // error_code:     35
```

When the request has a valid version (0-4), your broker should respond with error code 0, though this isn't tested in this stage.


## Notes

- The Kafka protocol's APIs are different from Kafka's core APIs. The core APIs are higher-level Java and Scala APIs that wrap around the Kafka protocol.
- You can assume that the tester will only send you an `ApiVersions` request. You don't need to check the `request_api_key` field in the header.
- For this stage, the tester will only assert that your `message_size` field is 4 bytes long—it won't check the value. You'll implement correct `message_size` values in a later stage.

# Handle ApiVersions requests 

## Your Task

In this stage, you'll implement the response body for the `ApiVersions` request.

### The `ApiVersions` API (Recap)

As a recap, the ApiVersions API returns the broker's supported API versions. The response includes a list of APIs, along with their minimum and maximum supported versions.

We've created an interactive protocol inspector to help you visualize the request and response structures:

- 🔎 ApiVersions Request (v4)
- 🔎 ApiVersions Response (v4)

### The `ApiVersions` Response Body

The `ApiVersions` response body (v4) has the following structure:

| Field | Data type | Description |
| :--- | :--- | :--- |
| `error_code` | `INT16` | Error code (`0` for successful requests) |
| `api_keys` | `COMPACT_ARRAY` | Array of supported APIs with version ranges |
| `throttle_time_ms` | `INT32` | Throttle time in milliseconds |
| `TAG_BUFFER` | `TAGGED_FIELDS` | Optional tagged fields |

Each entry in the `api_keys` array contains:

| Field | Data type | Description |
| :--- | :--- | :--- |
| `api_key` | `INT16` | The API identifier |
| `min_version` | `INT16` | Minimum supported version |
| `max_version` | `INT16` | Maximum supported version |
| `TAG_BUFFER` | `TAGGED_FIELDS` | Optional tagged fields |

For this stage, your response must include at least one entry for API key `18` (ApiVersions) with a `min_version` of `0` and `max_version` of `4`.

Here's an example of what your response might look like:

```bash
00 00 00 13  // message_size:      19 bytes
ab cd ef 12  // correlation_id:    (matches request)
00 00        // error_code:        0 (no error)
02           // api_keys array length:    1 element
00 12        // api_key:           18 (ApiVersions)
00 00        // min_version:       0
00 04        // max_version:       4
00           // TAG_BUFFER:        empty
00 00 00 00  // throttle_time_ms:  0
00           // TAG_BUFFER:        empty
```

This is the first stage where the tester will validate the `message_size` field. For example, if your response header is `4` bytes and your body is `15` bytes, your message_size should be `19`.

## Tests

The tester will execute your program like this:

```bash
$ ./your_program.sh
```

It will then connect to your server on port `9092` and send a valid `ApiVersions` (v4) request:

```bash
$ echo -n "0000001a0012000467890abc00096b61666b612d636c69000a6b61666b612d636c6904302e3100" | xxd -r -p | nc localhost 9092 | hexdump -C
```

Here's what the request looks like:

```bash
00 00 00 1a  // message_size:        26
00 12        // request_api_key:     18 (ApiVersions)
00 04        // request_api_version: 4
67 89 0a bc  // correlation_id:      1737034428
...          // rest of header and body
```

The tester will validate your response by checking that:

- The message_size field correctly represents the size of the header and body.
- The correlation ID in the response header matches the correlation ID in the request header.
- The error_code in the response body is 0.
- The response includes an entry for API key 18 (ApiVersions), where the min_version is 0 and the max_version is 4.
- No extra bytes remain after decoding all response fields.

## Notes

- The tester will always send you v4 of the ApiVersions request.
- From this stage onwards, the tester will start validating the first 4 bytes of your response (the message_size) in addition to the other checks.

----------------------------

# Serial requests

## Your task

In this stage, you'll add support for handling multiple sequential requests from the same client.

## Tests

The tester will execute your program like this:

```bash
$ ./your_program.sh
```

It'll then connect to your server on port 9092 and send a ApiVersions (v4) request, read the response, & validate the response.

Once a response is received, the tester will re-use the same connection to send multiple other `ApiVersions` (v4) requests.


For each response, the tester will validate that:

- The first 4 bytes of your response (the "message length") are valid.
- The correlation ID in the response header matches the correlation ID in the request header.
- The error code in the response body is 0 (No Error).
- The response body contains at least one entry for the API key 18 (ApiVersions).
- The MaxVersion for the ApiKey 18 is at least 4.

## Notes

- The tester will only send ApiVersions (v4) requests in this stage.
- If extra bytes are remaining after decoding all the fields of the response body, this will be considered an error.

# Concurrent requests

## Your tasks

In this stage, you'll add support for handling concurrent requests from multiple clients.

## Tests

The tester will execute your program like this:

```bash
$ ./your_program.sh
```

It'll then instantiate 2-3 clients. Each of these clients will connect to your server on port 9092 and send multiple `ApiVersions` (v4) requests.

For each response, the tester will validate that:

- The first 4 bytes of your response (the "message length") are valid.
- The correlation ID in the response header matches the correlation ID in the request header.
- The error code in the response body is 0 (No Error).
- The response body contains at least one entry for the API key 18 (ApiVersions).
- For ApiVersions, MinVersion is 0 and MaxVersion is 4.

## Notes

- The tester will only send ApiVersions (v4) requests in this stage.
- If extra bytes are remaining after decoding all the fields of the response body, this will be considered an error.

# Include DescribeTopicPartitions in ApiVersions

## Your Task

In this stage, you'll add an entry for the DescribeTopicPartitions API to the ApiVersions response.

### The `ApiVersions` API (Recap)

As a recap, the `ApiVersions` API returns the broker's supported API versions. The response includes a list of APIs, along with their minimum and maximum supported versions.

In previous stages, you implemented the `ApiVersions` response with a single entry for the `ApiVersions` API itself. Now you'll add a second entry for the `DescribeTopicPartitions` API.

### The DescribeTopicPartitions API

The `DescribeTopicPartitions` API returns metadata about topics and their partitions. For this stage, you only need to advertise support for it in the `ApiVersions` response. You'll implement the actual API handling in later stages.

Your `ApiVersions` response should now include two entries in the api_keys array:

- `ApiVersions` (API key `18`): `min_version` `0`, `max_version` `4`.
- `DescribeTopicPartitions` (API key `75`): `min_version` `0`, `max_version` `0`.

Here's an example of what your updated response might look like:

```bash
00 00 00 1d  // message_size:      29 bytes
ab cd ef 12  // correlation_id:    (matches request)
00 00        // error_code:        0 (no error)
03           // api_keys array:    2 elements (compact array encoding)
00 12        // api_key:           18 (ApiVersions)
00 00        // min_version:       0
00 04        // max_version:       4
00           // TAG_BUFFER:        empty
00 4b        // api_key:           75 (DescribeTopicPartitions)
00 00        // min_version:       0
00 00        // max_version:       0
00           // TAG_BUFFER:        empty
00 00 00 00  // throttle_time_ms:  0
00           // TAG_BUFFER:        empty
```

## Tests

The tester will execute your program like this:

```bash
$ ./your_program.sh /tmp/server.properties
```

It will then connect to your server on port `9092` and send a valid `ApiVersions` (v4) request:

```bash
$ echo -n "0000001a0012000467890abc00096b61666b612d636c69000a6b61666b612d636c6904302e3100" | xxd -r -p | nc localhost 9092 | hexdump -C
```

The tester will validate that:

   - The `message_size` field correctly represents the size of the header and body.
   - The correlation ID in the response header matches the correlation ID in the request header.
   - The `error_code` in the response body is `0` (No Error).
   - The response body includes entries for both API key 18 (`ApiVersions`) and API key 75 (`DescribeTopicPartitions`).
   - The API key `18` (`ApiVersions`) response has a `min_version` of `0` and a `max_version` of at least `4`.
   - The API key `75` (`DescribeTopicPartitions`) response has a `min_version` of `0` and a `max_version` of at least `0`

## Notes

   - You'll still need to include the entry for ApiVersions in your response to pass the previous stages.
   - We'll get to implementing the DescribeTopicPartitions request in later stages. For this stage, you only need to add an entry to the ApiVersions response.


# List for an unknown topic 

## Your Task

In this stage, you'll implement the DescribeTopicPartitions response for an unknown topic.

### The `DescribeTopicPartitions` API (Recap)

As a recap, the `DescribeTopicPartitions` API returns metadata about topics and their partitions. For this stage, you'll handle cases where a client requests a topic that doesn't exist.

We've created an interactive protocol inspector for the `DescribeTopicPartitions` request & response:

    - 🔎 DescribeTopicPartitions Request (v0)
    - 🔎 DescribeTopicPartitions Response (v0) - Unknown Topic
    
### Parsing the Request

To respond correctly, you'll need to parse the `DescribeTopicPartitions` request to extract the topic name. The `DescribeTopicPartitions` request (v0) contains:

| Field | Data type | Description |
| :--- | :--- | :--- |
| `topics` | `COMPACT_ARRAY` | Array of topics to get metadata for |
| `TAG_BUFFER` | `TAGGED_FIELDS` | Tagged fields |

Each topic in the `topics` array contains:

| Field | Data type | Description |
| :--- | :--- | :--- |
| `topic_name` | `COMPACT_STRING` | The topic name |
| `TAG_BUFFER` | `TAGGED_FIELDS` | Tagged 

For this stage, the tester will send a request with a single topic name. You'll need to extract this name and echo it back in your response.

### Response Header v1

In previous stages, you used response header v0, which only contained the correlation_id field. For this stage, you'll use response header v1, which has the following structure:

| Field | Data type | Description |
| :--- | :--- | :--- |
| `correlation_id` | `INT32` | Matches the request's correlation ID |
| `TAG_BUFFER` | `TAGGED_FIELDS` | Tagged fields |

The main difference is the addition of the `TAG_BUFFER` field. You can leave the `TAG_BUFFER` empty.

### The `DescribeTopicPartitions` Response Body

The `DescribeTopicPartitions` response body has the following structure:

| Field | Data type | Description |
| :--- | :--- | :--- |
| `throttle_time_ms` | `INT32` | Throttle time in milliseconds (use `0`) |
| `topics` | `COMPACT_ARRAY` | Array of topic metadata |
| `next_cursor` | `NULLABLE_INT8` | Pagination cursor (use `-1` for null) |
| `TAG_BUFFER` | `TAGGED_FIELDS` | Tagged fields |

Each topic in the `topics` array contains:

| Field | Data type | Description |
| :--- | :--- | :--- |
| `error_code` | `INT16` | Error code |
| `topic_name` | `COMPACT_STRING` | The topic name (from the request) |
| `topic_id` | `UUID` | Topic UUID |
| `is_internal` | `BOOLEAN` | Whether topic is internal |
| `partitions` | `COMPACT_ARRAY` | Array of partition metadata (empty for unknown) |
| `topic_authorized_operations` | `INT32` | Authorized operations bitfield (use `0`) |
| `TAG_BUFFER` | `TAGGED_FIELDS` | Tagged fields |

For this stage, you should treat all topics as unknown. For an unknown topic, your response should:

   - Set `error_code` to `3` (UNKNOWN_TOPIC_OR_PARTITION).
   - Echo back the `topic_name` from the request.
   - Set `topic_id` to 00000000-0000-0000-0000-000000000000 (all zeros).
   - Set `is_internal` to false.
   - Leave the `partitions` array empty.
   - Set `next_cursor` to `-1` (null).
   
Here's an example of what your response might look like for a topic named `"foo"`:

```bash
00 00 00 2f  // message_size:                 47 bytes
ab cd ef 12  // correlation_id:               (matches request)
00           // TAG_BUFFER:                   empty (response header v1)
00 00 00 00  // throttle_time_ms:             0
02           // topics array:                 1 element
00 03        // error_code:                   3 (UNKNOWN_TOPIC_OR_PARTITION)
04           // name length:                  3 (compact string)
66 6f 6f     // topic_name:                         "foo"
00 00 00 00  // topic_id:                     00000000-0000-0000-
00 00 00 00  //                               0000-000000000000
00 00 00 00  //                               (16 bytes total)
00 00 00 00  //
00           // is_internal:                  false
01           // partitions array:             0 elements (empty)
00 00 00 00  // topic_authorized_operations:  0
00           // TAG_BUFFER:                   empty
ff           // next_cursor:                  -1 (null)
00           // TAG_BUFFER:                   empty
```

## Tests

The tester will execute your program like this:

```bash
$ ./your_program.sh /tmp/server.properties
```

It will then connect to your server on port 9092 and send a DescribeTopicPartitions (v0) request containing a single topic name.

```bash
echo -n "00000020004b00000000000700096b61666b612d636c69000204666f6f0000000064ff00" | xxd -r -p | nc localhost 9092 | hexdump -C
```

The tester will validate that:

 - The `message_size` field correctly represents the size of the header and body.
 - The correlation ID in the response header matches the correlation ID in the request header.
 - The response uses response header v1 (with `TAG_BUFFER`).
 - The `error_code` in the response body is `3` (`UNKNOWN_TOPIC_OR_PARTITION`).
 - The response body should be a valid DescribeTopicPartitions (v0) Response.
 - The `topic_name` field in the response should be equal to the topic name sent in the request.
 - The `topic_id` field in the response should be equal to 00000000-0000-0000-0000-000000000000.
 - The `partitions` field in the response should be empty.
 - The value of `next_cursor` is `-1`, indicating that the cursor is null.
 
## Notes

   - You'll need to parse the DescribeTopicPartitions request in this stage to get the topic name to send in the response.
   - For now, you can assume that all topics are "unknown". We'll work on identifying actual vs. unknown topics in later stages.

# List for a single partition

## Your Task

In this stage, you'll implement the DescribeTopicPartitions response for a single topic

### The `DescribeTopicPartitions` API (Recap)

As a recap, the `DescribeTopicPartitions` API returns metadata about topics and their partitions. In previous stages, you treated all topics as unknown. For this stage, you'll read actual topic metadata (from a cluster metadata log) and send a valid response for that topic.

We've created an interactive protocol inspector for the cluster metadata format and the DescribeTopicPartitions response structure:

-  Cluster Metadata Log File
-  DescribeTopicPartitions Response (v0)

### Understanding the Cluster Metadata Log

Kafka stores metadata about topics in the `__cluster_metadata` topic. This is an internal topic that contains records about topic creation, partition assignments, and other cluster configuration. To check if a topic exists and get its metadata, you'll need to read the cluster metadata log file.

The log file is located at:

```bash
/tmp/kraft-combined-logs/__cluster_metadata-0/00000000000000000000.log
```

You'll need to parse this file to extract:

- Topic names and their UUIDs
- Partition IDs for each 

The Kafka documentation doesn't cover the internal structure of `__cluster_metadata` records in detail, but you can find the schema definitions in the Kafka source code.

### Building the Response for Existing Topics

- Set `error_code` to `0` (no error).
- Use the actual `topic_id` (UUID) from the cluster metadata, not all zeros.
- Include partition information in the `partitions` array.

Each partition entry in the `partitions` array contains:

| Field | Data type | Description |
| :--- | :--- | :--- |
| `error_code` | `INT16` | Error code (0 for valid partitions) |
| `partition_index` | `INT32` | The partition ID |
| `leader_id` | `INT32` | The broker ID hosting this partition |
| `leader_epoch` | `INT32` | The leader epoch |
| `replica_nodes` | `COMPACT_ARRAY` | Array of replica broker IDs |
| `isr_nodes` | `COMPACT_ARRAY` | Array of in-sync replica broker IDs |
| `eligible_leader_replicas` | `COMPACT_ARRAY` | Array of eligible leader replica broker IDs |
| `last_known_elr` | `COMPACT_ARRAY` | Array of last known eligible leader replicas |
| `offline_replicas` | `COMPACT_ARRAY` | Array of offline replica broker IDs |
| `TAG_BUFFER` | `TAGGED_FIELDS` | Tagged fields |

For this stage, the tester will send requests for topics with a single partition.

Here's an example response for a topic named `"foo"` with one partition:

```bash
00 00 00 4a  // message_size:                 74 bytes
ab cd ef 12  // correlation_id:               (matches request)
00           // TAG_BUFFER:                   empty (response header v1)
00 00 00 00  // throttle_time_ms:             0
02           // topics array:                 1 element
00 00        // error_code:                   0 (no error)
04           // name length:                  3 (compact string)
66 6f 6f     // name:                         "foo"
a1 b2 c3 d4  // topic_id:                     (actual UUID from metadata)
e5 f6 a7 b8  //                               (16 bytes total)
c9 d0 e1 f2  //
a3 b4 c5 d6  //
00           // is_internal:                  false
02           // partitions array:             1 element
00 00        // error_code:                   0 (no error)
00 00 00 00  // partition_index:              0
00 00 00 01  // leader_id:                    1
00 00 00 00  // leader_epoch:                 0
02           // replica_nodes:                1 element
00 00 00 01  //                               broker 1
02           // isr_nodes:                    1 element
00 00 00 01  //                               broker 1
01           // eligible_leader_replicas:     0 elements (empty)
01           // last_known_elr:               0 elements (empty)
01           // offline_replicas:             0 elements (empty)
00           // TAG_BUFFER:                   empty
00 00 00 00  // topic_authorized_operations:  0
00           // TAG_BUFFER:                   empty
ff           // next_cursor:                  -1 (null)
00           // TAG_BUFFER:                   empty
```

## Tests

The tester will execute your program like this:

```bash
$ ./your_program.sh /tmp/server.properties
```

It will then send a `DescribeTopicPartitions` (v0) request for a topic that exists with a single partition.

The tester will verify that:

- The `message_size` field correctly represents the size of the header and body.
- The correlation ID in the response header matches the correlation ID in the request header.
- The `error_code` in the topic entry is `0` (no error).
- The response is a valid `DescribeTopicPartitions` (v0) response.
- The `topic_name` field matches the topic name sent in the request.
- The `topic_id` matches the actual UUID from the cluster metadata.
- The `partitions` array contains one partition entry.
- The partition `error_code` is `0` (no error).
- The `partition_index` matches the partition ID from the metadata.
- The `next_cursor` value is `-1` (null).

## Notes

    - You'll need to parse the cluster metadata log file to extract the topic and partition information.
    - The official Kafka protocol documentation doesn't detail the `__cluster_metadata` structure. Refer to the Kafka source code for schema definitions.
   - The official `DescribeTopicPartitions` documentation contains the complete response schema.


# List for multiple partitions

## Your Task

In this stage, you'll implement the `DescribeTopicPartitions` response for a topic with multiple partitions.

### Handling Multiple Partitions

When a topic has multiple partitions, each partition gets its own entry in the `partitions` array. The structure of each partition entry remains the same as with previous stages.

For this stage, you'll respond with metadata for a topic that has two partitions. Each partition should have its own entry with the correct `partition_index`

## Tests

The tester will execute your program like this:

```bash
$ ./your_program.sh /tmp/server.properties
```

It will then send a `DescribeTopicPartitions` (v0) request for a topic that has two partitions.

The tester will verify that:

- The `message_size` field correctly represents the size of the header and body.
- The correlation ID in the response header matches the correlation ID in the request header.
- The `error_code` in the topic entry is 0 (no error).
- The response is a valid `DescribeTopicPartitions` (v0) response.
- The `topic_name` field matches the topic name sent in the request.
- The `topic_id` matches the actual UUID from the cluster metadata.
- The `partitions` array contains exactly two partition entries.
- Both partition entries have `error_code` of `0` (no error).
- Each `partition_index` matches the actual partition IDs from the metadata.
- The `next_cursor` value is `-1` (null).

##Notes

- Each partition should have its own complete entry in the partitions array with the correct partition_index.
- The official DescribeTopicPartitions documentation contains the complete response schema.


# List for multiple topics

## Your Task

In this stage, you'll implement the `DescribeTopicPartitions` response for multiple topics.

### Handling Multiple Topics

In previous stages, you responded with metadata for a single topic. Now you'll handle requests that ask about multiple topics at once.

The `DescribeTopicPartitions` request can include multiple topic names in the `topics` array. Your response should include a corresponding entry for each requested topic in the response's `topics` array.

The topics in your response must be sorted alphabetically by topic name. This ensures consistent ordering regardless of how the client sends the request.

For example, if a client requests topics `"zebra"` and `"apple"`, your response should list `"apple"` first, then `"zebra"`.

## Tests

The tester will execute your program like this:

```bash
$ ./your_program.sh /tmp/server.properties
```

It will then send a `DescribeTopicPartitions` (v0) request with two topic names. Each topic will have one or two partitions.

The tester will verify that:

- The `message_size` field correctly represents the size of the header and body.
- The correlation ID in the response header matches the correlation ID in the request header.
- The topics are sorted alphabetically by topic name.
- Each topic entry has an `error_code` of `0` (no error).
- Each `topic_name` matches one of the requested topics.
- Each `topic_id` matches the actual UUID from the cluster metadata.
- Each topic's `partitions` array contains the correct partition entries.
- All partition entries have an `error_code` of `0` (no error).
- Each `partition_index` matches the actual partition IDs from the metadata.
- The `next_cursor` value is `-1` (null).

## Notes

    - Topics must be sorted alphabetically by name in the response.
    - Each topic in the request gets its own complete entry in the response's topics array.
    - The official DescribeTopicPartitions documentation contains the complete response schema.

# Include Fetch in ApiVersions

## Your Task

In this stage, you'll add an entry for the Fetch API to the `ApiVersions` response.

🚧 We're still working on instructions for this stage. You can find notes on how the tester works below.

In the meantime, please use this link to ask questions on the forum.

## Tests

The tester will execute your program like this:
```bash
$ ./your_program.sh
```

It'll then connect to your server on port 9092 and send a valid `ApiVersions` (v4) request.

The tester will validate that:

   - The first 4 bytes of your response (the "message length") are valid.
   - The correlation ID in the response header matches the correlation ID in the request header.
   - The error code in the response body is 0 (No Error).
   - The response body contains at least one entry for the API key 1 (FETCH).
   - The MaxVersion for the Fetch API is atleast 16.

## Notes

   - You don't have to implement support for the Fetch request in this stage. We'll get to this in later stages.
   - You'll still need to include the entry for ApiVersions in your response to pass the previous stage.
   - The MaxVersion for the Fetch and ApiVersions are different. For ApiVersions, it is 4. For Fetch, it is 16.

# Fetch with no Topics

## Your Task

In this stage, you'll implement the Fetch response for a Fetch request with no topics.

🚧 We're still working on instructions for this stage. You can find notes on how the tester works below.

In the meantime, please use this link to ask questions on the forum.

## Tests

The tester will execute your program like this:

```bash
$ ./your_program.sh
```

It'll then connect to your server on port 9092 and send a `Fetch` (v16) request. The request will contain an empty array of topics.

The tester will validate that:

   - The first 4 bytes of your response (the "message length") are valid.
   - The correlation ID in the response header matches the correlation ID in the request header.
   - The error code in the response body is `0` (No Error).
   - The `throttle_time_ms` field in the response is `0`.
   - The `responses` field in the response has 0 elements (since the request had an empty array of topics).


## Notes
   - You don't need to parse the fields in the Fetch request in this stage, we'll get to this in later stages.
   - The official docs for the Fetch request can be found here. Make sure to scroll down to the "Fetch Response (Version: 16)" section.

# Fetch with an unknown topic

## Your Task

In this stage, you'll implement the Fetch response for an unknown topic.

🚧 We're still working on instructions for this stage. You can find notes on how the tester works below.

In the meantime, please use this link to ask questions on the forum.

## Tests

The tester will execute your program like this:
```bash
$ ./your_program.sh
```

It'll then connect to your server on port 9092 and send a Fetch (v16) request. This request will contain a single topic with an unknown topic ID (i.e. the topic doesn't exist yet).

The tester will validate that:

   - The first 4 bytes of your response (the "message length") are valid.
   - The correlation ID in the response header matches the correlation ID in the request header.
   - The error code in the response body is `0` (No Error).
   - The `throttle_time_ms` field in the response is `0`.
   - The `responses` field in the response has 1 element, and in that element:
       - The `topic_id` field matches what was sent in the request.
       - The `partitions` array has 1 element, and in that element:
       - The `partition_index` field is `0`.
       - The `error_code` field is `100` (UNKNOWNTOPICID).

## Notes
   - You'll need to parse the `Fetch` request in this stage to get the `topic_id` to send in the response.
   - The official docs for the `Fetch` request can be found here. Make sure to scroll down to the "Fetch Response (Version: 16)" section.
