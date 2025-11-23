# Testing the Partitioned Schema

This guide explains how to run the integration tests for the partitioned PostgreSQL schema adapter.

## Prerequisites

1. **Docker** and **Docker Compose** installed
2. **Go** 1.19 or later

## Running the Tests

### 1. Start PostgreSQL Database

From the project root directory:

```bash
docker-compose up -d postgres
```

This will start a PostgreSQL instance on `localhost:5432` with:
- Database: `watermill`
- User: `watermill`
- Password: `password`

### 2. Run All Partitioned Tests

```bash
# Run all partitioned tests
go test -v ./pkg/sql -run TestPartitioned

# Run specific test
go test -v ./pkg/sql -run TestPartitionedPubSub_BasicPublishSubscribe

# Run with short mode (skips high throughput test)
go test -v ./pkg/sql -run TestPartitioned -short
```

### 3. Run Tests with Custom PostgreSQL Host

If your PostgreSQL is running on a different host:

```bash
WATERMILL_TEST_POSTGRES_HOST=your-host:5432 go test -v ./pkg/sql -run TestPartitioned
```

### 4. Stop PostgreSQL

```bash
docker-compose down
```

## Available Tests

### Unit Tests
- `TestPartitionedInsertMarkers` - Validates SQL INSERT markers generation
- `TestPartitionedInsertArgs` - Tests partition key extraction from metadata

### Integration Tests

All integration tests require a running PostgreSQL instance:

1. **TestPartitionedPubSub_BasicPublishSubscribe**
   - Tests basic message publishing and subscribing
   - Verifies messages are received from different partitions
   - Duration: ~5 seconds

2. **TestPartitionedPubSub_OrderingWithinPartition**
   - Publishes 10 messages to the same partition
   - Verifies strict ordering within the partition
   - Duration: ~5 seconds

3. **TestPartitionedPubSub_ParallelProcessing**
   - Publishes messages across 3 partitions
   - Verifies parallel processing and ordering per partition
   - Duration: ~10 seconds

4. **TestPartitionedPubSub_ConsumerGroups**
   - Tests two independent consumer groups
   - Verifies both groups receive all messages
   - Duration: ~5 seconds

5. **TestPartitionedPubSub_WithPgxDriver**
   - Tests using the pgx driver instead of lib/pq
   - Verifies compatibility with pgx connection pool
   - Duration: ~5 seconds

6. **TestPartitionedPubSub_DefaultPartition**
   - Tests messages without partition keys
   - Verifies they go to the default partition
   - Duration: ~5 seconds

7. **TestPartitionedPubSub_MessageRedeliveryOnNack**
   - Tests message redelivery when nacked
   - Verifies nacked messages are re-consumed
   - Duration: ~5 seconds

8. **TestPartitionedPubSub_BatchSizeLimit**
   - Tests batch size limiting
   - Publishes 20 messages with batch size of 5
   - Verifies ordering is maintained across batches
   - Duration: ~10 seconds

9. **TestPartitionedPubSub_HighThroughput** (skipped in short mode)
   - Publishes 1000 messages across 10 partitions
   - Measures throughput and verifies ordering
   - Duration: ~30 seconds

10. **TestPartitionedPubSub_MixedPartitionKeys**
    - Tests various partition key strategies
    - User-based, numeric, and default partitioning
    - Duration: ~5 seconds

## Test Output Example

```
=== RUN   TestPartitionedPubSub_BasicPublishSubscribe
    pubsub_partitioned_test.go:85: Publishing messages to different partitions
    pubsub_partitioned_test.go:102: Received message: 1 from partition: partition-a
    pubsub_partitioned_test.go:102: Received message: 2 from partition: partition-b
    pubsub_partitioned_test.go:102: Received message: 3 from partition: partition-a
--- PASS: TestPartitionedPubSub_BasicPublishSubscribe (2.34s)

=== RUN   TestPartitionedPubSub_HighThroughput
    pubsub_partitioned_test.go:553: Publishing 1000 messages across 10 partitions
    pubsub_partitioned_test.go:575: Published 1000 messages in 1.234s (810.37 msg/sec)
    pubsub_partitioned_test.go:588: Received 100/1000 messages
    pubsub_partitioned_test.go:588: Received 200/1000 messages
    ...
    pubsub_partitioned_test.go:597: Consumed 1000 messages in 2.456s (407.19 msg/sec)
    pubsub_partitioned_test.go:625: Successfully verified ordering across 10 partitions
--- PASS: TestPartitionedPubSub_HighThroughput (3.69s)
```

## Continuous Integration

To run tests in CI:

```bash
# Start PostgreSQL
docker-compose up -d postgres

# Wait for PostgreSQL to be ready
sleep 5

# Run tests
go test -v ./pkg/sql -run TestPartitioned

# Cleanup
docker-compose down
```

## Troubleshooting

### Connection Refused
```
Error: dial tcp [::1]:5432: connect: connection refused
```
**Solution**: Start PostgreSQL with `docker-compose up -d postgres`

### Password Authentication Failed
```
Error: pq: password authentication failed for user "watermill"
```
**Solution**: Ensure you're using the correct connection string from docker-compose.yml

### Tests Timeout
```
Error: Timeout waiting for message 1
```
**Possible causes**:
- PostgreSQL is not running
- Database connection issues
- Messages not being published

**Solution**:
- Check PostgreSQL is running: `docker-compose ps`
- Check logs: `docker-compose logs postgres`
- Verify connection: `psql -h localhost -U watermill -d watermill`

### Slow Tests
If tests are running slowly:
- Use `-short` flag to skip the high throughput test
- Check PostgreSQL resource allocation
- Monitor system resources during test execution

## Performance Benchmarks

Expected performance on a typical development machine:

| Test | Messages | Partitions | Duration | Throughput |
|------|----------|------------|----------|------------|
| BasicPublishSubscribe | 3 | 2 | ~2s | - |
| OrderingWithinPartition | 10 | 1 | ~3s | - |
| ParallelProcessing | 15 | 3 | ~5s | - |
| BatchSizeLimit | 20 | 3 | ~8s | - |
| HighThroughput | 1000 | 10 | ~30s | 400-800 msg/sec |

Note: Throughput varies based on hardware, PostgreSQL configuration, and network latency.
