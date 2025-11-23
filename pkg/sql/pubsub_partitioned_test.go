package sql_test

import (
	"context"
	"fmt"
	"math/rand"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/ThreeDotsLabs/watermill"
	"github.com/ThreeDotsLabs/watermill-sql/v4/pkg/sql"
	"github.com/ThreeDotsLabs/watermill/message"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newPartitionedPostgresSchemaAdapter(batchSize int) *sql.PartitionedPostgreSQLSchema {
	return &sql.PartitionedPostgreSQLSchema{
		InitializeSchemaLock: rand.Intn(1000000),
		GenerateMessagesTableName: func(topic string) string {
			return fmt.Sprintf(`"test_partitioned_%s"`, topic)
		},
		GeneratePayloadType: func(topic string) string {
			return "BYTEA"
		},
		SubscribeBatchSize: batchSize,
	}
}

func newPartitionedPostgresOffsetsAdapter() sql.PartitionedPostgreSQLOffsetsAdapter {
	return sql.PartitionedPostgreSQLOffsetsAdapter{
		GenerateMessagesOffsetsTableName: func(topic string) string {
			return fmt.Sprintf(`"test_partitioned_offsets_%s"`, topic)
		},
	}
}

func newPartitionedPubSub(t *testing.T, beginner sql.Beginner, consumerGroup string, batchSize int) (message.Publisher, *sql.PartitionedSubscriber) {
	schemaAdapter := newPartitionedPostgresSchemaAdapter(batchSize)
	offsetsAdapter := newPartitionedPostgresOffsetsAdapter()

	publisher, err := sql.NewPublisher(
		beginner,
		sql.PublisherConfig{
			SchemaAdapter:        schemaAdapter,
			AutoInitializeSchema: true,
		},
		logger,
	)
	require.NoError(t, err)

	subscriber, err := sql.NewPartitionedSubscriber(
		beginner,
		sql.SubscriberConfig{
			ConsumerGroup: consumerGroup,

			PollInterval:     1 * time.Millisecond,
			ResendInterval:   5 * time.Millisecond,
			SchemaAdapter:    schemaAdapter,
			OffsetsAdapter:   offsetsAdapter,
			InitializeSchema: true,
		},
		logger,
	)
	require.NoError(t, err)

	return publisher, subscriber
}

func TestPartitionedPubSub_BasicPublishSubscribe(t *testing.T) {
	beginner := newPostgreSQL(t)
	topic := watermill.NewULID()
	publisher, subscriber := newPartitionedPubSub(t, beginner, "test_consumer_group", 100)
	defer subscriber.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	messages, err := subscriber.Subscribe(ctx, topic)
	require.NoError(t, err)

	// Publish messages to different partitions
	t.Log("Publishing messages to different partitions")

	msg1 := message.NewMessage("1", []byte("message-1"))
	msg1.Metadata.Set(sql.PartitionKeyMetadata, "partition-a")

	msg2 := message.NewMessage("2", []byte("message-2"))
	msg2.Metadata.Set(sql.PartitionKeyMetadata, "partition-b")

	msg3 := message.NewMessage("3", []byte("message-3"))
	msg3.Metadata.Set(sql.PartitionKeyMetadata, "partition-a")

	err = publisher.Publish(topic, msg1, msg2, msg3)
	require.NoError(t, err)

	// Collect messages
	received := make([]*message.Message, 0, 3)
	timeout := time.After(10 * time.Second)

	for i := 0; i < 3; i++ {
		select {
		case msg := <-messages:
			t.Logf("Received message: %s from partition: %s", msg.UUID, msg.Metadata.Get(sql.PartitionKeyMetadata))
			msg.Ack()
			received = append(received, msg)

		case <-timeout:
			t.Fatalf("Timeout waiting for message %d", i+1)
		}
	}

	// Verify all messages received
	assert.Len(t, received, 3)

	uuids := make([]string, 0, 3)
	for _, msg := range received {
		uuids = append(uuids, msg.UUID)
	}
	sort.Strings(uuids)

	assert.Equal(t, []string{"1", "2", "3"}, uuids)
}

func TestPartitionedPubSub_OrderingWithinPartition(t *testing.T) {
	beginner := newPostgreSQL(t)
	topic := watermill.NewULID()
	publisher, subscriber := newPartitionedPubSub(t, beginner, "test_consumer_group_ordering", 100)
	defer subscriber.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	messages, err := subscriber.Subscribe(ctx, topic)
	require.NoError(t, err)

	// Publish 10 messages to the same partition to test ordering
	t.Log("Publishing ordered messages to partition-a")

	msgsToPublish := make([]*message.Message, 10)
	for i := 0; i < 10; i++ {
		msg := message.NewMessage(watermill.NewULID(), []byte(fmt.Sprintf("message-%d", i)))
		msg.Metadata.Set(sql.PartitionKeyMetadata, "partition-a")
		msg.Metadata.Set("sequence", fmt.Sprintf("%d", i))
		msgsToPublish[i] = msg
	}

	err = publisher.Publish(topic, msgsToPublish...)
	require.NoError(t, err)

	// Collect messages
	received := make([]*message.Message, 0, 10)
	timeout := time.After(10 * time.Second)

	for i := 0; i < 10; i++ {
		select {
		case msg := <-messages:
			t.Logf("Received message sequence: %s", msg.Metadata.Get("sequence"))
			msg.Ack()
			received = append(received, msg)

		case <-timeout:
			t.Fatalf("Timeout waiting for message %d", i+1)
		}
	}

	// Verify ordering - all messages should arrive in order within the same partition
	assert.Len(t, received, 10)

	for i, msg := range received {
		expectedSeq := fmt.Sprintf("%d", i)
		actualSeq := msg.Metadata.Get("sequence")
		assert.Equal(t, expectedSeq, actualSeq, "Message %d out of order", i)
	}
}

func TestPartitionedPubSub_ParallelProcessing(t *testing.T) {
	beginner := newPostgreSQL(t)
	topic := watermill.NewULID()
	publisher, subscriber := newPartitionedPubSub(t, beginner, "test_consumer_group_parallel", 100)
	defer subscriber.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	messages, err := subscriber.Subscribe(ctx, topic)
	require.NoError(t, err)

	// Publish messages to 3 different partitions
	t.Log("Publishing messages to multiple partitions")

	partitions := []string{"partition-1", "partition-2", "partition-3"}
	msgsPerPartition := 5
	totalMessages := len(partitions) * msgsPerPartition

	for _, partition := range partitions {
		for i := 0; i < msgsPerPartition; i++ {
			msg := message.NewMessage(watermill.NewULID(), []byte(fmt.Sprintf("%s-msg-%d", partition, i)))
			msg.Metadata.Set(sql.PartitionKeyMetadata, partition)
			msg.Metadata.Set("partition", partition)
			msg.Metadata.Set("sequence", fmt.Sprintf("%d", i))

			err = publisher.Publish(topic, msg)
			require.NoError(t, err)
		}
	}

	// Collect messages and track processing
	var mu sync.Mutex
	processingTimes := make(map[string][]time.Time)
	received := make([]*message.Message, 0, totalMessages)

	timeout := time.After(15 * time.Second)

	for i := 0; i < totalMessages; i++ {
		select {
		case msg := <-messages:
			partition := msg.Metadata.Get("partition")

			mu.Lock()
			processingTimes[partition] = append(processingTimes[partition], time.Now())
			received = append(received, msg)
			mu.Unlock()

			t.Logf("Received message from %s, sequence: %s", partition, msg.Metadata.Get("sequence"))

			// Simulate some processing time
			time.Sleep(10 * time.Millisecond)

			msg.Ack()

		case <-timeout:
			t.Fatalf("Timeout waiting for message %d/%d", i+1, totalMessages)
		}
	}

	assert.Len(t, received, totalMessages)

	// Verify that messages from the same partition are in order
	mu.Lock()
	partitionMessages := make(map[string][]*message.Message)
	for _, msg := range received {
		partition := msg.Metadata.Get("partition")
		partitionMessages[partition] = append(partitionMessages[partition], msg)
	}
	mu.Unlock()

	for partition, msgs := range partitionMessages {
		t.Logf("Verifying order for %s", partition)
		assert.Len(t, msgs, msgsPerPartition, "Expected %d messages for %s", msgsPerPartition, partition)

		for i, msg := range msgs {
			expectedSeq := fmt.Sprintf("%d", i)
			actualSeq := msg.Metadata.Get("sequence")
			assert.Equal(t, expectedSeq, actualSeq, "Message out of order in %s", partition)
		}
	}
}

func TestPartitionedPubSub_ConsumerGroups(t *testing.T) {
	beginner := newPostgreSQL(t)
	topic := watermill.NewULID()

	// Create two subscribers in different consumer groups
	publisher, subscriber1 := newPartitionedPubSub(t, beginner, "consumer_group_1", 100)
	_, subscriber2 := newPartitionedPubSub(t, beginner, "consumer_group_2", 100)
	defer subscriber1.Close()
	defer subscriber2.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	messages1, err := subscriber1.Subscribe(ctx, topic)
	require.NoError(t, err)

	messages2, err := subscriber2.Subscribe(ctx, topic)
	require.NoError(t, err)

	// Publish messages
	t.Log("Publishing messages")

	msg1 := message.NewMessage("1", []byte("message-1"))
	msg1.Metadata.Set(sql.PartitionKeyMetadata, "partition-a")

	msg2 := message.NewMessage("2", []byte("message-2"))
	msg2.Metadata.Set(sql.PartitionKeyMetadata, "partition-b")

	err = publisher.Publish(topic, msg1, msg2)
	require.NoError(t, err)

	// Both consumer groups should receive all messages
	timeout := time.After(10 * time.Second)

	// Consumer group 1
	received1 := make([]*message.Message, 0, 2)
	for i := 0; i < 2; i++ {
		select {
		case msg := <-messages1:
			t.Logf("Consumer group 1 received: %s", msg.UUID)
			msg.Ack()
			received1 = append(received1, msg)
		case <-timeout:
			t.Fatalf("Consumer group 1: timeout waiting for message %d", i+1)
		}
	}

	// Consumer group 2
	received2 := make([]*message.Message, 0, 2)
	for i := 0; i < 2; i++ {
		select {
		case msg := <-messages2:
			t.Logf("Consumer group 2 received: %s", msg.UUID)
			msg.Ack()
			received2 = append(received2, msg)
		case <-timeout:
			t.Fatalf("Consumer group 2: timeout waiting for message %d", i+1)
		}
	}

	assert.Len(t, received1, 2)
	assert.Len(t, received2, 2)
}

func TestPartitionedPubSub_WithPgxDriver(t *testing.T) {
	beginner := newPgx(t)
	topic := watermill.NewULID()
	publisher, subscriber := newPartitionedPubSub(t, beginner, "test_pgx_consumer", 100)
	defer subscriber.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	messages, err := subscriber.Subscribe(ctx, topic)
	require.NoError(t, err)

	// Publish messages
	t.Log("Publishing messages with pgx driver")

	for i := 0; i < 5; i++ {
		msg := message.NewMessage(watermill.NewULID(), []byte(fmt.Sprintf("message-%d", i)))
		msg.Metadata.Set(sql.PartitionKeyMetadata, fmt.Sprintf("partition-%d", i%2))

		err = publisher.Publish(topic, msg)
		require.NoError(t, err)
	}

	// Collect messages
	received := make([]*message.Message, 0, 5)
	timeout := time.After(10 * time.Second)

	for i := 0; i < 5; i++ {
		select {
		case msg := <-messages:
			t.Logf("Received message from partition: %s", msg.Metadata.Get(sql.PartitionKeyMetadata))
			msg.Ack()
			received = append(received, msg)

		case <-timeout:
			t.Fatalf("Timeout waiting for message %d", i+1)
		}
	}

	assert.Len(t, received, 5)
}

func TestPartitionedPubSub_DefaultPartition(t *testing.T) {
	beginner := newPostgreSQL(t)
	topic := watermill.NewULID()
	publisher, subscriber := newPartitionedPubSub(t, beginner, "test_default_partition", 100)
	defer subscriber.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	messages, err := subscriber.Subscribe(ctx, topic)
	require.NoError(t, err)

	// Publish messages WITHOUT partition keys - should go to default partition
	t.Log("Publishing messages without partition keys")

	msg1 := message.NewMessage("1", []byte("message-1"))
	msg2 := message.NewMessage("2", []byte("message-2"))
	msg3 := message.NewMessage("3", []byte("message-3"))

	err = publisher.Publish(topic, msg1, msg2, msg3)
	require.NoError(t, err)

	// Collect messages - all should come from default partition in order
	received := make([]*message.Message, 0, 3)
	timeout := time.After(10 * time.Second)

	for i := 0; i < 3; i++ {
		select {
		case msg := <-messages:
			partitionKey := msg.Metadata.Get(sql.PartitionKeyMetadata)
			t.Logf("Received message: %s from partition: %s", msg.UUID, partitionKey)
			msg.Ack()
			received = append(received, msg)

		case <-timeout:
			t.Fatalf("Timeout waiting for message %d", i+1)
		}
	}

	assert.Len(t, received, 3)

	// Verify all messages came in order
	assert.Equal(t, "1", received[0].UUID)
	assert.Equal(t, "2", received[1].UUID)
	assert.Equal(t, "3", received[2].UUID)
}

func TestPartitionedPubSub_MessageRedeliveryOnNack(t *testing.T) {
	beginner := newPostgreSQL(t)
	topic := watermill.NewULID()
	publisher, subscriber := newPartitionedPubSub(t, beginner, "test_nack", 100)
	defer subscriber.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	messages, err := subscriber.Subscribe(ctx, topic)
	require.NoError(t, err)

	// Publish a message
	msg := message.NewMessage("test-nack-msg", []byte("test-payload"))
	msg.Metadata.Set(sql.PartitionKeyMetadata, "partition-nack")

	err = publisher.Publish(topic, msg)
	require.NoError(t, err)

	// Receive and nack the first delivery
	timeout := time.After(10 * time.Second)

	select {
	case msg := <-messages:
		t.Log("First delivery - nacking message")
		assert.Equal(t, "test-nack-msg", msg.UUID)
		msg.Nack()

	case <-timeout:
		t.Fatal("Timeout waiting for first delivery")
	}

	// Should receive the message again after nack
	select {
	case msg := <-messages:
		t.Log("Second delivery - acking message")
		assert.Equal(t, "test-nack-msg", msg.UUID)
		msg.Ack()

	case <-timeout:
		t.Fatal("Timeout waiting for redelivery")
	}
}

func TestPartitionedPubSub_BatchSizeLimit(t *testing.T) {
	beginner := newPostgreSQL(t)
	topic := watermill.NewULID()

	// Use a small batch size
	batchSize := 5
	publisher, subscriber := newPartitionedPubSub(t, beginner, "test_batch_size", batchSize)
	defer subscriber.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	messages, err := subscriber.Subscribe(ctx, topic)
	require.NoError(t, err)

	// Publish more messages than batch size across multiple partitions
	totalMessages := 20
	partitions := 3

	t.Logf("Publishing %d messages across %d partitions with batch size %d", totalMessages, partitions, batchSize)

	for i := 0; i < totalMessages; i++ {
		msg := message.NewMessage(watermill.NewULID(), []byte(fmt.Sprintf("message-%d", i)))
		msg.Metadata.Set(sql.PartitionKeyMetadata, fmt.Sprintf("partition-%d", i%partitions))
		msg.Metadata.Set("sequence", fmt.Sprintf("%d", i))

		err = publisher.Publish(topic, msg)
		require.NoError(t, err)
	}

	// Collect all messages
	received := make([]*message.Message, 0, totalMessages)
	timeout := time.After(15 * time.Second)

	for i := 0; i < totalMessages; i++ {
		select {
		case msg := <-messages:
			t.Logf("Received message %d from partition: %s", i+1, msg.Metadata.Get(sql.PartitionKeyMetadata))
			msg.Ack()
			received = append(received, msg)

		case <-timeout:
			t.Fatalf("Timeout waiting for message %d/%d", i+1, totalMessages)
		}
	}

	assert.Len(t, received, totalMessages)

	// Verify ordering within each partition
	partitionMessages := make(map[string][]*message.Message)
	for _, msg := range received {
		partition := msg.Metadata.Get(sql.PartitionKeyMetadata)
		partitionMessages[partition] = append(partitionMessages[partition], msg)
	}

	for partition, msgs := range partitionMessages {
		t.Logf("Verifying order for %s (%d messages)", partition, len(msgs))

		// Extract sequence numbers and verify they're in order
		sequences := make([]int, len(msgs))
		for i, msg := range msgs {
			seq := msg.Metadata.Get("sequence")
			seqInt, err := fmt.Sscanf(seq, "%d", &sequences[i])
			require.Equal(t, 1, seqInt)
			require.NoError(t, err)
		}

		// Check if sequences are monotonically increasing
		for i := 1; i < len(sequences); i++ {
			assert.Greater(t, sequences[i], sequences[i-1], "Messages out of order in partition %s", partition)
		}
	}
}

func TestPartitionedPubSub_HighThroughput(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping high throughput test in short mode")
	}

	beginner := newPostgreSQL(t)
	topic := watermill.NewULID()
	publisher, subscriber := newPartitionedPubSub(t, beginner, "test_high_throughput", 200)
	defer subscriber.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	messages, err := subscriber.Subscribe(ctx, topic)
	require.NoError(t, err)

	// Publish many messages across multiple partitions
	totalMessages := 1000
	partitionCount := 10

	t.Logf("Publishing %d messages across %d partitions", totalMessages, partitionCount)

	startPublish := time.Now()

	// Publish in batches for efficiency
	batchSize := 50
	for i := 0; i < totalMessages; i += batchSize {
		batch := make([]*message.Message, 0, batchSize)

		for j := 0; j < batchSize && i+j < totalMessages; j++ {
			idx := i + j
			msg := message.NewMessage(watermill.NewULID(), []byte(fmt.Sprintf("message-%d", idx)))
			msg.Metadata.Set(sql.PartitionKeyMetadata, fmt.Sprintf("partition-%d", idx%partitionCount))
			msg.Metadata.Set("index", fmt.Sprintf("%d", idx))
			batch = append(batch, msg)
		}

		err = publisher.Publish(topic, batch...)
		require.NoError(t, err)
	}

	publishDuration := time.Since(startPublish)
	t.Logf("Published %d messages in %v (%.2f msg/sec)", totalMessages, publishDuration, float64(totalMessages)/publishDuration.Seconds())

	// Consume all messages
	startConsume := time.Now()
	received := make([]*message.Message, 0, totalMessages)

	for i := 0; i < totalMessages; i++ {
		select {
		case msg := <-messages:
			msg.Ack()
			received = append(received, msg)

			if (i+1)%100 == 0 {
				t.Logf("Received %d/%d messages", i+1, totalMessages)
			}

		case <-ctx.Done():
			t.Fatalf("Context cancelled after receiving %d/%d messages", i, totalMessages)
		}
	}

	consumeDuration := time.Since(startConsume)
	t.Logf("Consumed %d messages in %v (%.2f msg/sec)", totalMessages, consumeDuration, float64(totalMessages)/consumeDuration.Seconds())

	assert.Len(t, received, totalMessages)

	// Verify ordering within each partition
	partitionMessages := make(map[string][]*message.Message)
	for _, msg := range received {
		partition := msg.Metadata.Get(sql.PartitionKeyMetadata)
		partitionMessages[partition] = append(partitionMessages[partition], msg)
	}

	for partition, msgs := range partitionMessages {
		// Extract indices and verify they're in order
		indices := make([]int, len(msgs))
		for i, msg := range msgs {
			idx := msg.Metadata.Get("index")
			var idxInt int
			_, err := fmt.Sscanf(idx, "%d", &idxInt)
			require.NoError(t, err)
			indices[i] = idxInt
		}

		// Check if indices are monotonically increasing
		for i := 1; i < len(indices); i++ {
			assert.Greater(t, indices[i], indices[i-1], "Messages out of order in partition %s", partition)
		}
	}

	t.Logf("Successfully verified ordering across %d partitions", len(partitionMessages))
}

func TestPartitionedPubSub_MixedPartitionKeys(t *testing.T) {
	beginner := newPostgreSQL(t)
	topic := watermill.NewULID()
	publisher, subscriber := newPartitionedPubSub(t, beginner, "test_mixed_partitions", 100)
	defer subscriber.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	messages, err := subscriber.Subscribe(ctx, topic)
	require.NoError(t, err)

	// Publish messages with various partition key strategies
	t.Log("Publishing messages with mixed partition strategies")

	// 1. User-based partitioning
	msg1 := message.NewMessage("1", []byte("user-event-1"))
	msg1.Metadata.Set(sql.PartitionKeyMetadata, "user-alice")

	msg2 := message.NewMessage("2", []byte("user-event-2"))
	msg2.Metadata.Set(sql.PartitionKeyMetadata, "user-bob")

	msg3 := message.NewMessage("3", []byte("user-event-3"))
	msg3.Metadata.Set(sql.PartitionKeyMetadata, "user-alice")

	// 2. No partition key (default)
	msg4 := message.NewMessage("4", []byte("default-partition"))

	// 3. Numeric partitioning
	msg5 := message.NewMessage("5", []byte("numeric-partition"))
	msg5.Metadata.Set(sql.PartitionKeyMetadata, "shard-0")

	err = publisher.Publish(topic, msg1, msg2, msg3, msg4, msg5)
	require.NoError(t, err)

	// Collect messages
	received := make([]*message.Message, 0, 5)
	timeout := time.After(10 * time.Second)

	for i := 0; i < 5; i++ {
		select {
		case msg := <-messages:
			partition := msg.Metadata.Get(sql.PartitionKeyMetadata)
			t.Logf("Received message %s from partition: %s", msg.UUID, partition)
			msg.Ack()
			received = append(received, msg)

		case <-timeout:
			t.Fatalf("Timeout waiting for message %d", i+1)
		}
	}

	assert.Len(t, received, 5)

	// Group by partition and verify user-alice messages are in order
	userAliceMessages := make([]*message.Message, 0)
	for _, msg := range received {
		if msg.Metadata.Get(sql.PartitionKeyMetadata) == "user-alice" {
			userAliceMessages = append(userAliceMessages, msg)
		}
	}

	assert.Len(t, userAliceMessages, 2)
	assert.Equal(t, "1", userAliceMessages[0].UUID)
	assert.Equal(t, "3", userAliceMessages[1].UUID)
}
