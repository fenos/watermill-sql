package sql

import (
	"fmt"
	"strings"
)

// PartitionedPostgreSQLOffsetsAdapter is an adapter for storing offsets in PostgreSQL database with partition support.
//
// This adapter is designed to work with PartitionedPostgreSQLSchema to support multiple subscribers with
// exactly-once delivery and guaranteed order within each partition.
//
// We are using FOR UPDATE in NextOffsetQuery to lock all partitions for the consumer group in the offsets table.
//
// When another consumer is trying to consume messages from the same partition, a deadlock will occur.
// After deadlock, the consumer will consume the next available message.
type PartitionedPostgreSQLOffsetsAdapter struct {
	// GenerateMessagesOffsetsTableName may be used to override how the messages/offsets table name is generated.
	GenerateMessagesOffsetsTableName func(topic string) string
}

func (a PartitionedPostgreSQLOffsetsAdapter) SchemaInitializingQueries(params OffsetsSchemaInitializingQueriesParams) ([]Query, error) {
	return []Query{
		{
			Query: `
				CREATE TABLE IF NOT EXISTS ` + a.MessagesOffsetsTable(params.Topic) + ` (
				consumer_group VARCHAR(255) NOT NULL,
				partition_key VARCHAR(255) NOT NULL,
				offset_acked BIGINT,
				last_processed_transaction_id xid8 NOT NULL,
				PRIMARY KEY(consumer_group, partition_key)
			)`,
		},
	}, nil
}

func (a PartitionedPostgreSQLOffsetsAdapter) NextOffsetQuery(params NextOffsetQueryParams) (Query, error) {
	// Query all partitions for this consumer group.
	// The FOR UPDATE lock ensures that no other consumer in the same group can process these partitions concurrently.
	return Query{
		Query: `
			SELECT
				partition_key,
				offset_acked,
				last_processed_transaction_id
			FROM ` + a.MessagesOffsetsTable(params.Topic) + `
			WHERE consumer_group=$1
			FOR UPDATE
		`,
		Args: []any{params.ConsumerGroup},
	}, nil
}

func (a PartitionedPostgreSQLOffsetsAdapter) AckMessageQuery(params AckMessageQueryParams) (Query, error) {
	// Group rows by partition_key to find the last offset for each partition
	partitionOffsets := make(map[string]Row)

	for _, row := range params.Rows {
		partitionKey, ok := row.ExtraData["partition_key"].(string)
		if !ok {
			return Query{}, fmt.Errorf("partition_key not found in ExtraData or is not a string")
		}

		// Keep the last row for each partition (rows are already ordered by partition, tx, offset)
		partitionOffsets[partitionKey] = row
	}

	if len(partitionOffsets) == 0 {
		return Query{}, fmt.Errorf("no rows to acknowledge")
	}

	// Build a batch upsert query for all partitions
	// Using VALUES clause with multiple rows for efficiency
	var valueClauses []string
	var args []any
	argIndex := 1

	for partitionKey, row := range partitionOffsets {
		valueClauses = append(valueClauses, fmt.Sprintf("($%d, $%d, $%d, $%d)", argIndex, argIndex+1, argIndex+2, argIndex+3))
		args = append(args,
			row.Offset,
			row.ExtraData["transaction_id"],
			params.ConsumerGroup,
			partitionKey,
		)
		argIndex += 4
	}

	ackQuery := `
		INSERT INTO ` + a.MessagesOffsetsTable(params.Topic) + `(offset_acked, last_processed_transaction_id, consumer_group, partition_key)
		VALUES ` + strings.Join(valueClauses, ", ") + `
		ON CONFLICT (consumer_group, partition_key)
		DO UPDATE SET
			offset_acked = excluded.offset_acked,
			last_processed_transaction_id = excluded.last_processed_transaction_id
	`

	return Query{ackQuery, args}, nil
}

func (a PartitionedPostgreSQLOffsetsAdapter) MessagesOffsetsTable(topic string) string {
	if a.GenerateMessagesOffsetsTableName != nil {
		return a.GenerateMessagesOffsetsTableName(topic)
	}
	return fmt.Sprintf(`"watermill_offsets_%s"`, topic)
}

func (a PartitionedPostgreSQLOffsetsAdapter) ConsumedMessageQuery(params ConsumedMessageQueryParams) (Query, error) {
	// Not needed for PostgreSQL - deadlock detection is handled by FOR UPDATE
	return Query{}, nil
}

func (a PartitionedPostgreSQLOffsetsAdapter) BeforeSubscribingQueries(params BeforeSubscribingQueriesParams) ([]Query, error) {
	// Insert a "zero offset" for the default partition.
	// This ensures that the FOR UPDATE lock in NextOffsetQuery works for new consumer groups.
	//
	// Additional partitions will be created automatically when messages are published to them
	// and acknowledged by the consumer (via the ON CONFLICT clause in AckMessageQuery).
	return []Query{
		{
			Query: `INSERT INTO ` + a.MessagesOffsetsTable(params.Topic) + ` (consumer_group, partition_key, offset_acked, last_processed_transaction_id)
					VALUES ($1, $2, 0, '0')
					ON CONFLICT DO NOTHING;`,
			Args: []any{params.ConsumerGroup, DefaultPartitionKey},
		},
	}, nil
}
