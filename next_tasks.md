# Fetch with an empty topic

## Your Task

In this stage, you'll implement the Fetch response for a topic with no messages.

🚧 We're still working on instructions for this stage. You can find notes on how the tester works below.

In the meantime, please use this link to ask questions on the forum.

## Tests

The tester will execute your program like this:

```bash
$ ./your_program.sh
```
It'll then connect to your server on port 9092 and send a Fetch (v16) request. The request will contain a single topic with a topic ID that exists. However, the topic has no messages assigned to it (i.e. the log file is empty).

The tester will validate that:

   - The first 4 bytes of your response (the "message length") are valid.
   - The correlation ID in the response header matches the correlation ID in the request header.
   - The error code in the response body is `0` (No Error).
   - The `throttle_time_ms` field in the response is `0`.
   - The `responses` field in the response has 1 element, and in that element:
       - The `topic_id` field matches what was sent in the request.
       - The `partitions` array has 1 element, and in that element:
       - The `partition_index` field is `0`.
       - The `error_code` field is `0` (No Error).
       - The `records` array has `0` elements.

## Notes

   - You'll need to parse the `Fetch` request in this stage to get the `topic_id` to send in the response.
   - The official docs for the `Fetch` request can be found here. Make sure to scroll down to the "Fetch Response (Version: 16)" section.

# Fetch single message from disk

## Your Task

In this stage, you'll implement the Fetch response for a topic with a single message, reading it from disk.

🚧 We're still working on instructions for this stage. You can find notes on how the tester works below.

In the meantime, please use this link to ask questions on the forum.

## Tests

The tester will execute your program like this:

```bash
$ ./your_program.sh
```
It'll then connect to your server on port 9092 and send a Fetch (v16) request. The request will contain a single topic with a topic ID that exists. The topic has a single message assigned to it.

The tester will validate that:

   - The first 4 bytes of your response (the "message length") are valid.
   - The correlation ID in the response header matches the correlation ID in the request header.
   - The error code in the response body is 0 (No Error).
   - The `throttle_time_ms` field in the response is 0.
   - The `responses` field in the response has 1 element, and in that element:
       - The `topic_id` field matches what was sent in the request.
       - The `partitions` array has 1 element, and in that element:
       - The `partition_index` field is 0.
       - The `error_code` field is 0 (No Error).
       - The `records` array has 1 element.
           - The entire `RecordBatch` content is read from disk. (We will compare the contents of the RecordBatch with the contents of the log file to verify this.)

# Notes
    - You'll need to parse the `Fetch` request in this stage to get the topic_id to send in the response.
    - The official docs for the `Fetch` request can be found here. Make sure to scroll down to the "Fetch Response (Version: 16)" section.

# Fetch multiple messages from disk

## Your Task

In this stage, you'll implement the Fetch response for a topic with multiple messages, reading them from disk.

🚧 We're still working on instructions for this stage. You can find notes on how the tester works below.

In the meantime, please use this link to ask questions on the forum.

# Tests

The tester will execute your program like this:

```bash
$ ./your_program.sh
```

It'll then connect to your server on port 9092 and send a Fetch (v16) request. The request will contain a single topic with a topic ID that exists. The topic has multiple messages assigned to it (but written to a single partition).

The tester will validate that:

   - The first 4 bytes of your response (the "message length") are valid.
   - The correlation ID in the response header matches the correlation ID in the request header.
   - The error code in the response body is `0` (No Error).
   - The `throttle_time_ms` field in the response is 0.
   - The `responses` field in the response has 1 element, and in that element:
       - The `topic_id` field matches what was sent in the request.
       - The `partitions` array has 1 element, and in that element:
       - The `partition_index` field matches what was sent in the request.
       - The `error_code` field is 0 (No Error).
       - The `records` array has the correct number of elements.
           - The entire `RecordBatch` content is read from disk. (We will compare the contents of the `RecordBatch` with the contents of the log file to verify this.)

## Notes
   - You'll need to parse the `Fetch` request in this stage to get the topic_id to send in the response.
   - The official docs for the `Fetch` request can be found here. Make sure to scroll down to the "Fetch Response (Version: 16)" section.

# Include Produce in ApiVersions

## Your Task

In this stage, you'll implement adding the Produce API to the ApiVersions response.

### The Produce API

The Produce API (API key `0`) is used to produce messages to a Kafka topic.

We've created an interactive protocol inspector for the request & response structures for Produce:

   - 🔎 Produce Request (v11)
   - 🔎 Produce Response (v11)

In this stage, you'll only need to add an entry for the `Produce` API to the `ApiVersions` response you implemented in earlier stages. This lets clients know that your broker supports the `Produce` API. We'll get to responding to Produce requests in later stages.

### Tests

The tester will execute your program like this:

```bash
$ ./your_program.sh /tmp/server.properties
```
It'll then connect to your server on port 9092 and send a valid `ApiVersions` (v4) request.

The tester will validate that:

   - The first 4 bytes of your response (the "message length") are valid.
   - The correlation ID in the response header matches the correlation ID in the request header.
   - The error code in the response body is `0` (`NO_ERROR`).
   - The response body contains at least one entry for the API key `0` (`Produce`).
   - The `MaxVersion` for the `Produce` API is at least 11.

## Notes

   - You don't have to implement support for handling `Produce` requests in this stage. We'll get to this in later stages.
   - You'll still need to include the entry for `ApiVersions` in your response to pass earlier stages.
   - The `MaxVersion` for `Produce` and `ApiVersions` are different. For `ApiVersions`, it is 4. For `Produce`, it is 11.

# Respond for invalid topic or partition

## Your Task

In this stage, you'll implement the Produce response for invalid topics or partitions.

### Produce API Response for Invalid Topics or Partitions

When a Kafka broker receives a `Produce` request, it needs to validate that both the topic and partition exist. If either the topic or partition doesn't exist, it returns an appropriate error code and response.

For this stage, you can hardcode the error response - assume that all `Produce` requests are for invalid topics or partitions and return the error code `3` (`UNKNOWN_TOPIC_OR_PARTITION`). In the next stage, you'll implement handling success responses.

We've created an interactive protocol inspector for the request & response structures for `Produce`:

   - 🔎 Produce Request (v11)
   - 🔎 Produce Response (v11) - Invalid Topic or Partition

## Tests

The tester will execute your program like this:

```bash
$ ./your_program.sh /tmp/server.properties
```

It'll then connect to your server on port 9092 and send two Produce (v11) requests: the first request will be valid topic but invalid partition, and the second request will be invalid topic.

For the responses of both requests, the tester will validate that:

   - The first 4 bytes of your response (the "message length") are valid.
   - The correlation ID in the response header matches the correlation ID in the request header.
   - The throttle_time_ms field in the response is 0.
   - The topics field has 1 element, and in that element:
       - The name field matches the topic name in the request.
       - The partitions field has 1 element, and in that element:
       - The error_code is 3 (UNKNOWN_TOPIC_OR_PARTITION).
       - The index field matches the partition in the request.
       - The base_offset field is -1.
       - The log_append_time_ms field is -1.
       - The log_start_offset field is -1.

## Notes

   - You'll need to parse the `Produce` request in this stage to get the topic name and partition to send in the response.
   - You can hardcode the error response in this stage. We'll get to actually checking for valid topics and partitions in later stages.
   - The official docs for the `Produce` API can be found here. Make sure to scroll down to the "(Version: 11)" section.

# Respond for valid topic and partition

## Your Task

In this stage, you'll implement the Produce response for valid topics and partitions.

## Produce API Response for Valid Topics

When a Kafka broker receives a Produce request, it needs to validate that both the topic and partition exist. If either the topic or partition doesn't exist, it returns an appropriate error code and response.

The broker performs validation in this order:

    1. Topic validation: Check if the topic exists by reading the __cluster_metadata topic's log file
    2. Partition validation: If the topic exists, check if the partition exists within that topic

## Topic Validation

To validate that a topic exists, the broker reads the __`cluster_metadata` topic's log file, located at `/tmp/kraft-combined-logs/__cluster_metadata-0/00000000000000000000.log`. Inside the log file, the broker finds the topic's metadata, which is a record (inside a `RecordBatch`) with a payload of type `TOPIC_RECORD`. If there exists a `TOPIC_RECORD` with the given topic name and the topic ID, the topic exists.

# Partition Validation

To validate that a partition exists, the broker reads the same __cluster_metadata topic's log file and finds the partition's metadata, which is a record (inside a RecordBatch) with a payload of type PARTITION_RECORD.

A partition is considered to exist if there is a PARTITION_RECORD that matches:

    - the requested partition ID,
    - the UUID of the topic it belongs to,
    - the UUID of the log directory where the partition is stored.

We've also created an interactive protocol inspector for the __cluster_metadata topic's log file:

   - 🔎 Cluster Metadata Log File

## Tests

The tester will execute your program like this:

```bash
$ ./your_program.sh /tmp/server.properties
```

It'll then connect to your server on port 9092 and send a Produce (v11) request with a valid topic and partition.

The tester will validate that:

   - The first 4 bytes of your response (the "message length") are valid.
   - The `correlation` ID in the response header matches the correlation ID in the request header.
   - The `throttle_time_ms` field in the response is 0.
   - The `topics` field has 1 element, and in that element:
       - The `name` field matches the topic name in the request.
       - The `partitions` field has 1 element, and in that element:
       - The `error_code` is 0 (`NO_ERROR`).
       - The `index` field matches the partition in the request.
       - The `base_offset` field is 0 (signifying that this is the first record in the partition).
       - The `log_append_time_ms` field is -1 (signifying that the timestamp is the latest).
       - The `log_start_offset` field is 0.

## Notes

   - The official docs for the Produce API can be found here. Make sure to scroll down to the "(Version: 11)" section.
   - The official Kafka docs don't cover the structure of records inside the __cluster_metadata topic, but you can find the definitions in the Kafka source code here.

# Produce a single record

## Your Task

In this stage, you'll implement producing a single record to disk.

### Producing records

When a Kafka broker receives a `Produce` request, it needs to validate that the topic and partition exist (using the __`cluster_metadata` topic's log file), store the record in the appropriate log file using Kafka's on-disk format, and return a successful response.

The record must be persisted to the topic's log file at `<log-dir>/<topic-name>-<partition-index>/00000000000000000000.log` using Kafka's `RecordBatch` format.

## Tests

The tester will execute your program like this:
```bash
$ ./your_program.sh /tmp/server.properties
```
It'll then connect to your server on port 9092 and send a Produce (v11) request with a single recordBatch containing a single record.

The tester will validate that:

   - The first 4 bytes of your response (the "message length") are valid.
   - The correlation ID in the response header matches the correlation ID in the request header.
   - The `throttle_time_ms` field in the response is 0.
   - The `topics` field has 1 element, and in that element:
       - The `name` field matches the topic name in the request.
       - The `partitions` field has 1 element, and in that element:
       - The `error_code` is 0 (NO_ERROR).
       - The `index` field matches the partition in the request.
       - The `base_offset` field is 0 (signifying that this is the first record in the partition).
       - The `log_append_time_ms` field is `-1` (signifying that the timestamp is the latest).
       - The `log_start_offset` field is `0`.
    The record is persisted to the appropriate log file on disk at `<log-dir>/<topic-name>-<partition-index>/00000000000000000000.log`.

## Notes

   - The on-disk log files must be stored in `RecordBatch` format. You should write each `RecordBatch` from the request directly to the log file of the appropriate topic's partition.
   - The official docs for the `Produce` API can be found here. Make sure to scroll down to the "(Version: 11)" section.

# Produce multiple records

## Your Task

In this stage, you'll implement producing multiple records in a single request.

### Producing multiple records

When a Kafka broker receives a `Produce` request containing a `RecordBatch` with multiple records, it needs to validate that the topic and partition exist, assign sequential offsets to each record within the batch, and store the entire batch to the log file. The `RecordBatch` containing multiple records must be stored as a single unit to the topic's log file at `<log-dir>/<topic-name>-<partition-index>/00000000000000000000.log`.

We've created an interactive protocol inspector for the request & response structures for Produce:

   - 🔎 Produce Request (v11)
   - 🔎 Produce Response (v11)

## Tests

The tester will execute your program like this:

```bash
$ ./your_program.sh /tmp/server.properties
```

It'll then connect to your server on port 9092 and send a Produce (v11) request containing a RecordBatch with multiple records.

The tester will validate that:

   - The first 4 bytes of your response (the "message length") are valid.
   - The correlation ID in the response header matches the correlation ID in the request header.
   - The `throttle_time_ms` field in the response is `0`.
   - The `topics` field has 1 element, and in that element:
       - The `name` field matches the topic name in the request.
       - The `partitions` field has 1 element, and in that element:
       - The `error_code` is `0` (`NO_ERROR`).
       - The `index` field matches the partition in the request.
       - The `base_offset` field is `0` (the base offset for the batch).
       - The `log_append_time_ms` field is `-1` (signifying that the timestamp is the latest).
       - The `log_start_offset` field is 0.
    - The `RecordBatch` sent in the request is written in `<log-dir>/<topic-name>-<partition-index>/00000000000000000000.log.`

## Notes

   - The on-disk log files must be stored in `RecordBatch` format. You should write each RecordBatch from the request directly to the log file of the appropriate topic's partition.
   - The official docs for the Produce API can be found here. Make sure to scroll down to the "(Version: 11)" section.

# Produce to multiple partitions

## Your Task

In this stage, you'll implement producing to multiple partitions of the same topic.

### Producing to multiple partitions

When a Kafka broker receives a `Produce` request targeting multiple partitions of the same topic, it needs to validate that the topic and all partitions exist, write records to each partition's log file independently, and return a response containing results for all partitions.

We've created an interactive protocol inspector for the request & response structures for `Produce`:

   - 🔎 Produce Request (v11)
   - 🔎 Produce Response (v11)

## Tests

The tester will execute your program like this:

```bash
$ ./your_program.sh /tmp/server.properties
```

It'll then connect to your server on port 9092 and send a `Produce` (v11) request targeting multiple partitions of the same topic. The request will contain multiple `RecordBatches,` one for each partition. Each `RecordBatch` will contain a single record.

The tester will validate that:

   - The first 4 bytes of your response (the "message length") are valid.
   - The correlation ID in the response header matches the correlation ID in the request header.
   - The `throttle_time_ms` field in the response is `0`.
   - The `topics` field has 1 element, and in that element:
       - The `name` field matches the topic name in the request.
       - The `partitions` field has multiple elements (one for each partition in the request), and in each element:
       - The `error_code` is `0` (`NO_ERROR`).
       - The `index` field matches the partition index in the request.
       - The `base_offset` field is `0` (signifying that this is the first record in each partition).
       - The `log_append_time_ms` field is `-1` (signifying that the timestamp is the latest).
       - The `log_start_offset` field is `0`.
   - Each `RecordBatch` is persisted to the appropriate log file on disk at `<log-dir>/<topic-name>-<partition-index>/00000000000000000000.log`.

## Notes
   - The on-disk log files must be stored in `RecordBatch` format. You should write each `RecordBatch` from the request directly to the log file of the appropriate topic's partition.
   - The official docs for the Produce API can be found here. Make sure to scroll down to the "(Version: 11)" section.

# Produce to multiple partitions of multiple topics

## Your Task

In this stage, you'll implement producing to multiple partitions of multiple topics.

### Producing to multiple partitions of multiple topics

When a Kafka broker receives a `Produce` request targeting multiple partitions of multiple topics, it needs to validate that all topics and partitions exist, write records to each partition's log file independently, and return a response containing results for all topics and partitions.

We've created an interactive protocol inspector for the request & response structures for Produce:

   - 🔎 Produce Request (v11)
   - 🔎 Produce Response (v11)

## Tests

The tester will execute your program like this:

```bash
$ ./your_program.sh /tmp/server.properties
```

It'll then connect to your server on port 9092 and send a `Produce` (v11) request targeting multiple partitions of multiple topics. The request will contain multiple `RecordBatches`, one for each partition of each topic. Each `RecordBatch` will contain a single record.

The tester will validate that:

   - The first 4 bytes of your response (the "message length") are valid.
   - The `correlation` ID in the response header matches the correlation ID in the request header.
   - The `throttle_time_ms` field in the response is `0.`
   - The `topics` field has multiple elements (one for each topic in the request), and in each element:
       - The `name` field matches the topic name in the request.
       - The `partitions` field has multiple elements (one for each partition of that topic in the request), and in each element:
       - The `error_code` is `0` (`NO_ERROR`).
       - The `index` field matches the partition index in the request.
       - The `base_offset` field is `0` (signifying that this is the first record in each partition).
       - The `log_append_time_ms` field is `-1` (signifying that the timestamp is the latest).
       - The `log_start_offset` field is `0.`
    - Each `RecordBatch` is persisted to the appropriate log file on disk at `<log-dir>/<topic-name>-<partition-index>/00000000000000000000.log`.

## Notes
   - The on-disk log files must be stored in `RecordBatch` format. You should write each `RecordBatch` from the request directly to the log file of the appropriate topic's partition.
   - The official docs for the `Produce` API can be found here. Make sure to scroll down to the "(Version: 11)" section.

