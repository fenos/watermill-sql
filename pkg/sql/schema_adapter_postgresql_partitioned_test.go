package sql

import (
	"fmt"
	"testing"

	"github.com/ThreeDotsLabs/watermill/message"
	"github.com/stretchr/testify/assert"
)

func TestPartitionedInsertMarkers(t *testing.T) {
	testCases := []struct {
		Count          int
		ExpectedOutput string
	}{
		{
			Count:          0,
			ExpectedOutput: "",
		},
		{
			Count:          1,
			ExpectedOutput: "($1,$2,$3,$4,pg_current_xact_id())",
		},
		{
			Count:          2,
			ExpectedOutput: "($1,$2,$3,$4,pg_current_xact_id()),($5,$6,$7,$8,pg_current_xact_id())",
		},
		{
			Count: 5,
			ExpectedOutput: "($1,$2,$3,$4,pg_current_xact_id())," +
				"($5,$6,$7,$8,pg_current_xact_id())," +
				"($9,$10,$11,$12,pg_current_xact_id())," +
				"($13,$14,$15,$16,pg_current_xact_id())," +
				"($17,$18,$19,$20,pg_current_xact_id())",
		},
	}

	schema := PartitionedPostgreSQLSchema{}
	for _, tc := range testCases {
		t.Run(fmt.Sprintf("%d", tc.Count), func(t *testing.T) {
			output := schema.partitionedInsertMarkers(tc.Count)
			assert.Equal(t, tc.ExpectedOutput, output)
		})
	}
}

func TestPartitionedInsertArgs(t *testing.T) {
	schema := PartitionedPostgreSQLSchema{}

	t.Run("message with partition key", func(t *testing.T) {
		msg := message.NewMessage("uuid-1", []byte("payload-1"))
		msg.Metadata.Set(PartitionKeyMetadata, "partition-a")
		msg.Metadata.Set("custom-key", "custom-value")

		args, err := schema.partitionedInsertArgs([]*message.Message{msg})
		assert.NoError(t, err)
		assert.Len(t, args, 4)
		assert.Equal(t, "partition-a", args[0])
		assert.Equal(t, "uuid-1", args[1])
		assert.Equal(t, message.Payload([]byte("payload-1")), args[2])
		// args[3] is JSON metadata
	})

	t.Run("message without partition key uses default", func(t *testing.T) {
		msg := message.NewMessage("uuid-2", []byte("payload-2"))

		args, err := schema.partitionedInsertArgs([]*message.Message{msg})
		assert.NoError(t, err)
		assert.Len(t, args, 4)
		assert.Equal(t, DefaultPartitionKey, args[0])
		assert.Equal(t, "uuid-2", args[1])
	})

	t.Run("multiple messages with different partitions", func(t *testing.T) {
		msg1 := message.NewMessage("uuid-1", []byte("payload-1"))
		msg1.Metadata.Set(PartitionKeyMetadata, "partition-a")

		msg2 := message.NewMessage("uuid-2", []byte("payload-2"))
		msg2.Metadata.Set(PartitionKeyMetadata, "partition-b")

		msg3 := message.NewMessage("uuid-3", []byte("payload-3"))
		// No partition key set

		args, err := schema.partitionedInsertArgs([]*message.Message{msg1, msg2, msg3})
		assert.NoError(t, err)
		assert.Len(t, args, 12) // 4 args per message * 3 messages

		// Check partition keys
		assert.Equal(t, "partition-a", args[0])
		assert.Equal(t, "partition-b", args[4])
		assert.Equal(t, DefaultPartitionKey, args[8])
	})
}
