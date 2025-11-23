package sql

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/ThreeDotsLabs/watermill/message"
)

const (
	// PartitionKeyMetadata is the metadata key used to specify the partition key for a message.
	// If not set, a default partition key will be used.
	PartitionKeyMetadata = "partition_key"

	// DefaultPartitionKey is used when no partition key is specified in the message metadata.
	DefaultPartitionKey = "default"
)

// PartitionedPostgreSQLSchema is an implementation of SchemaAdapter for PostgreSQL with partition support.
// It allows messages to be partitioned by a partition key, enabling parallel processing while maintaining
// ordering within each partition. Consumer groups are supported, allowing multiple consumers to independently
// replay the stream.
type PartitionedPostgreSQLSchema struct {
	// GenerateMessagesTableName may be used to override how the messages table name is generated.
	GenerateMessagesTableName func(topic string) string

	// GeneratePayloadType is the type of the payload column in the messages table.
	// By default, it's JSON. If your payload is not JSON, you can use BYTEA.
	GeneratePayloadType func(topic string) string

	// SubscribeBatchSize is the total number of messages to be queried at once across all partitions.
	//
	// Higher value increases the chance of message re-delivery in case of crash or networking issues.
	// 1 is the safest value, but it may have a negative impact on performance when consuming a lot of messages.
	//
	// Default value is 100.
	SubscribeBatchSize int

	// InitializeSchemaInTransaction determines if the schema should be initialized in a transaction.
	// By default, it happens in a transaction due to the following:
	// https://stackoverflow.com/questions/74261789/postgres-create-table-if-not-exists-%E2%87%92-23505
	// Flip this to false if you want to initialize the schema without a transaction.
	InitializeSchemaWithoutTransaction bool

	// InitializeSchemaLock is a PostgreSQL advisory lock to be acquired before initializing the schema.
	// If empty and InitializeSchemaWithoutTransaction is false, a default will be used.
	InitializeSchemaLock int
}

func (s PartitionedPostgreSQLSchema) SchemaInitializingQueries(params SchemaInitializingQueriesParams) ([]Query, error) {
	// Create the partitioned messages table.
	// The primary key is (partition_key, transaction_id, offset) to ensure ordering within each partition.
	// We also create an index to optimize queries by partition and transaction.
	createMessagesTable := `
		CREATE TABLE IF NOT EXISTS ` + s.MessagesTable(params.Topic) + ` (
			"offset" BIGSERIAL,
			"partition_key" VARCHAR(255) NOT NULL,
			"uuid" VARCHAR(36) NOT NULL,
			"created_at" TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
			"payload" ` + s.PayloadColumnType(params.Topic) + ` DEFAULT NULL,
			"metadata" JSON DEFAULT NULL,
			"transaction_id" xid8 NOT NULL,
			PRIMARY KEY ("partition_key", "transaction_id", "offset")
		);
	`

	// Create index for efficient querying by partition and transaction
	indexName := s.indexName(params.Topic)
	createIndex := `
		CREATE INDEX IF NOT EXISTS ` + indexName + `
		ON ` + s.MessagesTable(params.Topic) + ` ("partition_key", "transaction_id", "offset");
	`

	queries := []Query{
		{Query: createMessagesTable},
		{Query: createIndex},
	}

	if !s.InitializeSchemaWithoutTransaction {
		lock := DefaultSchemaInitializationLock("watermill")
		if s.InitializeSchemaLock > 0 {
			lock = s.InitializeSchemaLock
		}

		queries = append([]Query{
			{Query: fmt.Sprintf("SELECT pg_advisory_xact_lock(%d);", lock)},
		}, queries...)
	}

	return queries, nil
}

func (s PartitionedPostgreSQLSchema) InsertQuery(params InsertQueryParams) (Query, error) {
	insertQuery := fmt.Sprintf(
		`INSERT INTO %s (partition_key, uuid, payload, metadata, transaction_id) VALUES %s`,
		s.MessagesTable(params.Topic),
		s.partitionedInsertMarkers(len(params.Msgs)),
	)

	args, err := s.partitionedInsertArgs(params.Msgs)
	if err != nil {
		return Query{}, err
	}

	return Query{insertQuery, args}, nil
}

func (s PartitionedPostgreSQLSchema) partitionedInsertMarkers(count int) string {
	result := strings.Builder{}

	index := 1
	for i := 0; i < count; i++ {
		result.WriteString(fmt.Sprintf("($%d,$%d,$%d,$%d,pg_current_xact_id()),", index, index+1, index+2, index+3))
		index += 4
	}

	return strings.TrimRight(result.String(), ",")
}

func (s PartitionedPostgreSQLSchema) partitionedInsertArgs(msgs []*message.Message) ([]any, error) {
	args := make([]any, 0, len(msgs)*4)

	for _, msg := range msgs {
		// Extract partition key from metadata
		partitionKey := msg.Metadata.Get(PartitionKeyMetadata)
		if partitionKey == "" {
			partitionKey = DefaultPartitionKey
		}

		// Marshal metadata to JSON (always marshal, even if empty, to get {} instead of nil)
		metadataJSON, err := json.Marshal(msg.Metadata)
		if err != nil {
			return nil, fmt.Errorf("could not marshal metadata to JSON: %w", err)
		}

		args = append(args, partitionKey, string(msg.UUID), msg.Payload, metadataJSON)
	}

	return args, nil
}

func (s PartitionedPostgreSQLSchema) batchSize() int {
	if s.SubscribeBatchSize == 0 {
		return 100
	}

	return s.SubscribeBatchSize
}

func (s PartitionedPostgreSQLSchema) SelectQuery(params SelectQueryParams) (Query, error) {
	// Query pulls messages from all partitions in a single SELECT.
	// It uses a CTE to get offsets for all partitions, then joins with the messages table.
	// Messages are ordered by partition_key, transaction_id, and offset to ensure correct processing.

	nextOffsetParams := NextOffsetQueryParams{
		Topic:         params.Topic,
		ConsumerGroup: params.ConsumerGroup,
	}

	nextOffsetQuery, err := params.OffsetsAdapter.NextOffsetQuery(nextOffsetParams)
	if err != nil {
		return Query{}, err
	}

	// Similar optimization strategy as DefaultPostgreSQLSchema to avoid query planner mis-estimation
	// Uses LEFT JOIN to include messages from partitions that don't have offset rows yet
	selectQuery := `
	SELECT * FROM (
		WITH partition_offsets AS (
			` + nextOffsetQuery.Query + `
		)

		SELECT m."offset", m.partition_key, m.transaction_id, m.uuid, m.payload, m.metadata
		FROM ` + s.MessagesTable(params.Topic) + ` m
		LEFT JOIN partition_offsets po ON m.partition_key = po.partition_key

		WHERE
		(
			-- For partitions with offset tracking
			(
				po.partition_key IS NOT NULL
				AND
				(
					(
						m.transaction_id = po.last_processed_transaction_id
						AND
						m."offset" > COALESCE(po.offset_acked, 0)
					)
					OR
					(m.transaction_id > po.last_processed_transaction_id)
				)
			)
			OR
			-- For new partitions without offset tracking yet
			(
				po.partition_key IS NULL
			)
		)
		AND
			m.transaction_id < pg_snapshot_xmin(pg_current_snapshot())
	) AS messages
	ORDER BY
		partition_key ASC,
		transaction_id ASC,
		"offset" ASC
	LIMIT ` + fmt.Sprintf("%d", s.batchSize())

	return Query{selectQuery, nextOffsetQuery.Args}, nil
}

func (s PartitionedPostgreSQLSchema) UnmarshalMessage(params UnmarshalMessageParams) (Row, error) {
	r := Row{}
	var transactionID XID8
	var partitionKey string

	err := params.Row.Scan(&r.Offset, &partitionKey, &transactionID, &r.UUID, &r.Payload, &r.Metadata)
	if err != nil {
		return Row{}, fmt.Errorf("could not scan message row: %w", err)
	}

	msg := message.NewMessage(string(r.UUID), r.Payload)

	if r.Metadata != nil {
		err = json.Unmarshal(r.Metadata, &msg.Metadata)
		if err != nil {
			return Row{}, fmt.Errorf("could not unmarshal metadata as JSON: %w", err)
		}
	}

	r.Msg = msg
	r.ExtraData = map[string]any{
		"transaction_id": transactionID,
		"partition_key":  partitionKey,
	}

	return r, nil
}

func (s PartitionedPostgreSQLSchema) MessagesTable(topic string) string {
	if s.GenerateMessagesTableName != nil {
		return s.GenerateMessagesTableName(topic)
	}
	return fmt.Sprintf(`"watermill_%s"`, topic)
}

func (s PartitionedPostgreSQLSchema) indexName(topic string) string {
	if s.GenerateMessagesTableName != nil {
		// Extract the unquoted table name and append the index suffix
		tableName := s.GenerateMessagesTableName(topic)
		// Remove quotes if present and add index suffix, then quote the whole thing
		return fmt.Sprintf(`%s_partition_tx_idx`, strings.Trim(tableName, `"`))
	}
	return fmt.Sprintf(`"watermill_%s_partition_tx_idx"`, topic)
}

func (s PartitionedPostgreSQLSchema) PayloadColumnType(topic string) string {
	if s.GeneratePayloadType == nil {
		return "JSON"
	}

	return s.GeneratePayloadType(topic)
}

func (s PartitionedPostgreSQLSchema) SubscribeIsolationLevel() sql.IsolationLevel {
	// For Postgres Repeatable Read is enough.
	return sql.LevelRepeatableRead
}

func (s PartitionedPostgreSQLSchema) RequiresTransaction() bool {
	return !s.InitializeSchemaWithoutTransaction
}
