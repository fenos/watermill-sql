# Partitioned PostgreSQL Schema for Watermill

This document describes the partitioned schema adapter for PostgreSQL that supports parallel message processing across partitions while maintaining ordering within each partition.

## Overview

The partitioned schema adapter provides:

- **Partition Support**: Messages are organized by partition keys, enabling strong ordering guarantees within each partition
- **Consumer Groups**: Multiple consumer groups can independently replay the entire message stream
- **Parallel Processing**: The `PartitionedSubscriber` processes messages from different partitions concurrently for higher throughput
- **Ordering Guarantees**: Messages within the same partition are always processed in order
- **Exactly-Once Delivery**: Maintains exactly-once delivery semantics within each partition

## Components

### 1. PartitionedPostgreSQLSchema

Schema adapter that adds partition key support to the standard PostgreSQL schema.

**Features:**
- Adds `partition_key` column to messages table
- Extracts partition key from message metadata (key: `partition_key`)
- Falls back to `default` partition if no key is specified
- Optimized queries for partition-aware message retrieval

### 2. PartitionedPostgreSQLOffsetsAdapter

Offsets adapter that tracks consumer progress per partition.

**Features:**
- Stores offsets separately for each (consumer_group, partition_key) combination
- Batch updates for efficient acknowledgment of multiple partitions
- FOR UPDATE locking to prevent concurrent consumption

### 3. PartitionedSubscriber

Subscriber that processes messages from different partitions in parallel.

**Features:**
- Fetches messages in batches across all partitions
- Groups messages by partition key
- Spawns goroutines to process each partition concurrently
- Maintains sequential processing within each partition
- Single transaction for all acknowledgments

## Usage

### Basic Setup

```go
import (
    "github.com/ThreeDotsLabs/watermill-sql/v4/pkg/sql"
    "github.com/ThreeDotsLabs/watermill/message"
)

// Create schema and offsets adapters
schemaAdapter := sql.PartitionedPostgreSQLSchema{}
offsetsAdapter := sql.PartitionedPostgreSQLOffsetsAdapter{}

// Create publisher
publisher, err := sql.NewPublisher(
    db,
    sql.PublisherConfig{
        SchemaAdapter:        schemaAdapter,
        AutoInitializeSchema: true,
    },
    logger,
)

// Create partitioned subscriber
subscriber, err := sql.NewPartitionedSubscriber(
    db,
    sql.SubscriberConfig{
        ConsumerGroup:    "my-consumer-group",
        SchemaAdapter:    schemaAdapter,
        OffsetsAdapter:   offsetsAdapter,
        InitializeSchema: true,
    },
    logger,
)
```

### Publishing Messages with Partition Keys

```go
// Create a message and set the partition key in metadata
msg := message.NewMessage(watermill.NewULID(), []byte("payload"))
msg.Metadata.Set(sql.PartitionKeyMetadata, "user-123")

err := publisher.Publish("my-topic", msg)
```

**Partition Key Strategies:**

1. **User/Entity ID**: Partition by user ID to ensure all events for a user are processed in order
   ```go
   msg.Metadata.Set(sql.PartitionKeyMetadata, fmt.Sprintf("user-%s", userID))
   ```

2. **Resource Type**: Partition by resource type or category
   ```go
   msg.Metadata.Set(sql.PartitionKeyMetadata, "orders")
   ```

3. **Hash-based**: Distribute messages evenly using a hash
   ```go
   hash := hashFunction(someValue) % numPartitions
   msg.Metadata.Set(sql.PartitionKeyMetadata, fmt.Sprintf("partition-%d", hash))
   ```

4. **Default Partition**: If no partition key is set, messages go to the "default" partition
   ```go
   msg := message.NewMessage(watermill.NewULID(), []byte("payload"))
   // No partition key set - will use sql.DefaultPartitionKey
   ```

### Subscribing to Messages

```go
messages, err := subscriber.Subscribe(ctx, "my-topic")
if err != nil {
    panic(err)
}

for msg := range messages {
    // Process message
    // Messages from different partitions may arrive concurrently
    // Messages from the same partition are always in order

    processMessage(msg)

    msg.Ack()
}
```

### Configuration Options

```go
schemaAdapter := sql.PartitionedPostgreSQLSchema{
    // Override table name generation
    GenerateMessagesTableName: func(topic string) string {
        return fmt.Sprintf(`"custom_%s"`, topic)
    },

    // Batch size for consuming messages (across all partitions)
    SubscribeBatchSize: 100,

    // Use BYTEA instead of JSON for payload
    GeneratePayloadType: func(topic string) string {
        return "BYTEA"
    },
}

offsetsAdapter := sql.PartitionedPostgreSQLOffsetsAdapter{
    // Override offsets table name
    GenerateMessagesOffsetsTableName: func(topic string) string {
        return fmt.Sprintf(`"custom_offsets_%s"`, topic)
    },
}
```

## Database Schema

### Messages Table

```sql
CREATE TABLE "watermill_<topic>" (
    "offset" BIGSERIAL,
    "partition_key" VARCHAR(255) NOT NULL,
    "uuid" VARCHAR(36) NOT NULL,
    "created_at" TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    "payload" JSON DEFAULT NULL,
    "metadata" JSON DEFAULT NULL,
    "transaction_id" xid8 NOT NULL,
    PRIMARY KEY ("partition_key", "transaction_id", "offset")
);

CREATE INDEX "watermill_<topic>_partition_tx_idx"
    ON "watermill_<topic>" ("partition_key", "transaction_id", "offset");
```

### Offsets Table

```sql
CREATE TABLE "watermill_offsets_<topic>" (
    consumer_group VARCHAR(255) NOT NULL,
    partition_key VARCHAR(255) NOT NULL,
    offset_acked BIGINT,
    last_processed_transaction_id xid8 NOT NULL,
    PRIMARY KEY(consumer_group, partition_key)
);
```

## Performance Considerations

### Batch Size

The `SubscribeBatchSize` controls how many messages are fetched in a single query across ALL partitions:

- **Higher values** (e.g., 500-1000): Better throughput but higher risk of message re-delivery on crash
- **Lower values** (e.g., 10-100): Safer but may reduce throughput
- **Default**: 100 messages

### Partition Count

The number of partitions affects parallelism:

- **More partitions**: Higher parallelism, better throughput for CPU-bound workloads
- **Fewer partitions**: Better ordering guarantees, simpler to reason about
- **Sweet spot**: Typically 4-16 partitions per topic

### Consumer Groups

Each consumer group tracks its own offsets per partition:

- Independent progress tracking
- Allows different consumers to replay the stream at different speeds
- Useful for separating concerns (e.g., "analytics" vs "processing" groups)

## Example: Processing User Events

```go
package main

import (
    "context"
    "database/sql"
    "fmt"
    "log"

    "github.com/ThreeDotsLabs/watermill"
    watermill_sql "github.com/ThreeDotsLabs/watermill-sql/v4/pkg/sql"
    "github.com/ThreeDotsLabs/watermill/message"
)

func main() {
    logger := watermill.NewStdLogger(false, false)

    // Connect to PostgreSQL
    db, err := sql.Open("postgres", "postgres://user:pass@localhost/db?sslmode=disable")
    if err != nil {
        log.Fatal(err)
    }
    beginner := watermill_sql.BeginnerFromStdSQL(db)

    // Setup publisher
    publisher, err := watermill_sql.NewPublisher(
        beginner,
        watermill_sql.PublisherConfig{
            SchemaAdapter:        watermill_sql.PartitionedPostgreSQLSchema{},
            AutoInitializeSchema: true,
        },
        logger,
    )
    if err != nil {
        log.Fatal(err)
    }

    // Setup subscriber
    subscriber, err := watermill_sql.NewPartitionedSubscriber(
        beginner,
        watermill_sql.SubscriberConfig{
            ConsumerGroup:    "user-event-processor",
            SchemaAdapter:    watermill_sql.PartitionedPostgreSQLSchema{},
            OffsetsAdapter:   watermill_sql.PartitionedPostgreSQLOffsetsAdapter{},
            InitializeSchema: true,
        },
        logger,
    )
    if err != nil {
        log.Fatal(err)
    }

    // Publish user events
    for i := 1; i <= 100; i++ {
        userID := fmt.Sprintf("user-%d", (i%10)+1) // 10 users

        msg := message.NewMessage(
            watermill.NewULID(),
            []byte(fmt.Sprintf(`{"event":"user_action","user_id":"%s","action_id":%d}`, userID, i)),
        )

        // Partition by user ID to ensure all events for a user are processed in order
        msg.Metadata.Set(watermill_sql.PartitionKeyMetadata, userID)

        if err := publisher.Publish("user-events", msg); err != nil {
            log.Fatal(err)
        }
    }

    // Subscribe and process
    messages, err := subscriber.Subscribe(context.Background(), "user-events")
    if err != nil {
        log.Fatal(err)
    }

    for msg := range messages {
        userID := msg.Metadata.Get(watermill_sql.PartitionKeyMetadata)

        // All events for the same user are guaranteed to arrive in order
        // Events for different users may be processed concurrently

        fmt.Printf("Processing event for %s: %s\n", userID, string(msg.Payload))

        msg.Ack()
    }
}
```

## Migration from Default Schema

If you're migrating from `DefaultPostgreSQLSchema` to `PartitionedPostgreSQLSchema`, you'll need to:

1. **Create new tables** with partition support (different schema)
2. **Migrate data** if needed (add partition_key column)
3. **Update code** to use new schema and subscriber
4. **Choose partition strategy** and update publishers to set partition keys

**Note**: The partitioned and default schemas are not compatible and use different table structures.

## Testing

See `pubsub_partitioned_test.go` for comprehensive integration tests including:

- Basic publish/subscribe
- Ordering guarantees within partitions
- Parallel processing across partitions
- Consumer group independence

Run tests:
```bash
WATERMILL_TEST_POSTGRES_HOST=localhost go test -v -run TestPartitioned
```

## Limitations

1. **PostgreSQL Only**: This implementation is specific to PostgreSQL and uses PostgreSQL-specific features (xid8, advisory locks)
2. **Partition Key Required for Ordering**: Messages without partition keys go to the default partition
3. **No Partition Rebalancing**: Adding/removing partitions requires manual intervention
4. **Transaction Isolation**: Uses Repeatable Read isolation level (required for correctness)

## Best Practices

1. **Choose Meaningful Partition Keys**: Use business entities (user ID, order ID, etc.) as partition keys
2. **Balance Partition Distribution**: Avoid hot partitions by distributing load evenly
3. **Monitor Partition Lag**: Track per-partition offsets to identify slow consumers
4. **Set Appropriate Batch Size**: Balance throughput vs. safety based on your use case
5. **Handle Errors Gracefully**: Implement retry logic and dead-letter queues for failed messages
