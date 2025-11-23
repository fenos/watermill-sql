package sql

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/ThreeDotsLabs/watermill"
	"github.com/ThreeDotsLabs/watermill/message"
)

// PartitionedSubscriber is similar to Subscriber but processes messages from different partitions in parallel.
// This allows for higher throughput while maintaining message ordering within each partition.
//
// Messages are fetched in batches, grouped by partition key, and then processed concurrently across partitions.
// Within each partition, messages are processed sequentially to maintain ordering guarantees.
type PartitionedSubscriber struct {
	consumerIdBytes  []byte
	consumerIdString string

	db     Beginner
	config SubscriberConfig

	subscribeWg *sync.WaitGroup
	closing     chan struct{}
	closed      uint32

	logger watermill.LoggerAdapter
}

// NewPartitionedSubscriber creates a new PartitionedSubscriber.
// The SchemaAdapter should be a PartitionedPostgreSQLSchema and OffsetsAdapter should be a PartitionedPostgreSQLOffsetsAdapter.
func NewPartitionedSubscriber(db Beginner, config SubscriberConfig, logger watermill.LoggerAdapter) (*PartitionedSubscriber, error) {
	if db == nil {
		return nil, errors.New("db is nil")
	}
	config.setDefaults()
	err := config.validate()
	if err != nil {
		return nil, fmt.Errorf("invalid config: %w", err)
	}

	if logger == nil {
		logger = watermill.NopLogger{}
	}

	idBytes, idStr, err := newSubscriberID()
	if err != nil {
		return &PartitionedSubscriber{}, fmt.Errorf("cannot generate subscriber id: %w", err)
	}
	logger = logger.With(watermill.LogFields{"subscriber_id": idStr})

	sub := &PartitionedSubscriber{
		consumerIdBytes:  idBytes,
		consumerIdString: idStr,

		db:     db,
		config: config,

		subscribeWg: &sync.WaitGroup{},
		closing:     make(chan struct{}),

		logger: logger,
	}

	return sub, nil
}

func (s *PartitionedSubscriber) Subscribe(ctx context.Context, topic string) (o <-chan *message.Message, err error) {
	if atomic.LoadUint32(&s.closed) == 1 {
		return nil, ErrSubscriberClosed
	}

	if err = validateTopicName(topic); err != nil {
		return nil, err
	}

	if s.config.InitializeSchema {
		if err := s.SubscribeInitialize(topic); err != nil {
			return nil, err
		}
	}

	bsq, err := s.config.OffsetsAdapter.BeforeSubscribingQueries(BeforeSubscribingQueriesParams{
		Topic:         topic,
		ConsumerGroup: s.config.ConsumerGroup,
	})
	if err != nil {
		return nil, fmt.Errorf("cannot get before subscribing queries: %w", err)
	}

	if len(bsq) >= 1 {
		err := runInTx(ctx, s.db, func(ctx context.Context, tx Tx) error {
			for _, q := range bsq {
				s.logger.Debug("Executing before subscribing query", watermill.LogFields{
					"query": q,
				})

				_, err := tx.ExecContext(ctx, q.Query, q.Args...)
				if err != nil {
					return fmt.Errorf("cannot execute before subscribing query: %w", err)
				}
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
	}

	// the information about closing the subscriber is propagated through ctx
	ctx, cancel := context.WithCancel(ctx)
	out := make(chan *message.Message)

	s.subscribeWg.Add(1)
	go func() {
		s.consume(ctx, topic, out)
		close(out)
		cancel()
	}()

	return out, nil
}

func (s *PartitionedSubscriber) consume(ctx context.Context, topic string, out chan *message.Message) {
	defer s.subscribeWg.Done()

	logger := s.logger.With(watermill.LogFields{
		"topic":          topic,
		"consumer_group": s.config.ConsumerGroup,
	})

	var sleepTime time.Duration = 0
	for {
		select {
		case <-s.closing:
			logger.Info("Discarding queued message, subscriber closing", nil)
			return

		case <-ctx.Done():
			logger.Info("Stopping consume, context canceled", nil)
			return

		case <-time.After(sleepTime): // Wait if needed
		}

		noMsg, err := s.query(ctx, topic, out, logger)
		backoff := s.config.BackoffManager.HandleError(logger, noMsg, err)
		if backoff != 0 {
			logFields := watermill.LogFields{
				"wait_time": backoff,
				"no_msg":    noMsg,
			}
			if err != nil {
				logFields.Add(watermill.LogFields{"err": err.Error()})
			}
			logger.Trace("Backing off querying", logFields)
		}
		sleepTime = backoff
	}
}

func (s *PartitionedSubscriber) query(
	ctx context.Context,
	topic string,
	out chan *message.Message,
	logger watermill.LoggerAdapter,
) (noMsg bool, err error) {
	txOptions := &sql.TxOptions{
		Isolation: s.config.SchemaAdapter.SubscribeIsolationLevel(),
	}
	tx, err := s.db.BeginTx(ctx, txOptions)
	if err != nil {
		return false, fmt.Errorf("could not begin tx for querying: %w", err)
	}

	defer func() {
		if err != nil {
			rollbackErr := tx.Rollback()
			if rollbackErr != nil && !errors.Is(rollbackErr, sql.ErrTxDone) {
				logger.Error("could not rollback tx for querying message", rollbackErr, watermill.LogFields{
					"query_err": err,
				})
			}
		} else {
			commitErr := tx.Commit()
			if commitErr != nil &&
				!errors.Is(commitErr, sql.ErrTxDone) &&
				!errors.Is(commitErr, pgx.ErrTxCommitRollback) {
				logger.Error("could not commit tx for querying message", commitErr, nil)
			}
		}
	}()

	selectQuery, err := s.config.SchemaAdapter.SelectQuery(
		SelectQueryParams{
			Topic:          topic,
			ConsumerGroup:  s.config.ConsumerGroup,
			OffsetsAdapter: s.config.OffsetsAdapter,
		},
	)
	if err != nil {
		return false, fmt.Errorf("could not get select query: %w", err)
	}

	logger.Trace("Querying message", watermill.LogFields{
		"query":      selectQuery.Query,
		"query_args": sqlArgsToLog(selectQuery.Args),
	})

	rows, err := tx.QueryContext(ctx, selectQuery.Query, selectQuery.Args...)
	if err != nil {
		return false, fmt.Errorf("could not query message: %w", err)
	}

	defer func() {
		if rowsCloseErr := rows.Close(); rowsCloseErr != nil {
			err = errors.Join(err, fmt.Errorf("could not close rows: %w", err))
		}
	}()

	messageRows := make([]Row, 0)

	for rows.Next() {
		row, err := s.config.SchemaAdapter.UnmarshalMessage(UnmarshalMessageParams{
			Row: rows,
		})
		if errors.Is(err, sql.ErrNoRows) {
			return true, nil
		} else if err != nil {
			return false, fmt.Errorf("could not unmarshal message from query: %w", err)
		}

		messageRows = append(messageRows, row)
	}

	if len(messageRows) == 0 {
		return true, nil
	}

	// Group messages by partition key
	partitionedRows := make(map[string][]Row)
	for _, row := range messageRows {
		partitionKey, ok := row.ExtraData["partition_key"].(string)
		if !ok {
			return false, fmt.Errorf("partition_key not found in ExtraData or is not a string")
		}

		partitionedRows[partitionKey] = append(partitionedRows[partitionKey], row)
	}

	logger.Debug("Processing messages from partitions", watermill.LogFields{
		"total_messages":  len(messageRows),
		"partition_count": len(partitionedRows),
	})

	// Process each partition in parallel
	var wg sync.WaitGroup
	ackedRowsMu := sync.Mutex{}
	ackedRows := make([]Row, 0, len(messageRows))
	processingErr := atomic.Value{} // stores error

	for partitionKey, rows := range partitionedRows {
		wg.Add(1)

		partitionKey := partitionKey // capture for goroutine
		rows := rows                 // capture for goroutine

		go func() {
			defer wg.Done()

			partitionLogger := logger.With(watermill.LogFields{
				"partition_key":   partitionKey,
				"partition_count": len(rows),
			})

			partitionLogger.Debug("Processing partition", nil)

			// Process messages sequentially within the partition to maintain order
			for _, row := range rows {
				// Check if another partition already encountered an error
				if processingErr.Load() != nil {
					return
				}

				acked, err := s.processMessage(ctx, topic, row, tx, out, partitionLogger)
				if err != nil {
					processingErr.Store(err)
					return
				}

				if !acked {
					// Message was nacked or context cancelled, stop processing this partition
					return
				}

				// Add to acked rows
				ackedRowsMu.Lock()
				ackedRows = append(ackedRows, row)
				ackedRowsMu.Unlock()
			}

			partitionLogger.Debug("Finished processing partition", nil)
		}()
	}

	// Wait for all partitions to finish
	wg.Wait()

	// Check if any partition encountered an error
	if errVal := processingErr.Load(); errVal != nil {
		return false, fmt.Errorf("could not process messages: %w", errVal.(error))
	}

	// If no messages were acked, return early
	if len(ackedRows) == 0 {
		return true, nil
	}

	// Acknowledge all acked messages
	ackQuery, err := s.config.OffsetsAdapter.AckMessageQuery(
		AckMessageQueryParams{
			Topic:         topic,
			LastRow:       ackedRows[len(ackedRows)-1], // Not really used for partitioned, but required by interface
			Rows:          ackedRows,
			ConsumerGroup: s.config.ConsumerGroup,
		},
	)
	if err != nil {
		return false, fmt.Errorf("could not get ack message query: %w", err)
	}

	logger.Trace("Executing ack message query", watermill.LogFields{
		"query":      ackQuery.Query,
		"query_args": sqlArgsToLog(ackQuery.Args),
	})

	result, err := tx.ExecContext(ctx, ackQuery.Query, ackQuery.Args...)
	if err != nil {
		return false, fmt.Errorf("could not get args for acking the message: %w", err)
	}

	rowsAffected, _ := result.RowsAffected()

	logger.Trace("Executed ack message query", watermill.LogFields{
		"rows_affected": rowsAffected,
	})

	return false, nil
}

func (s *PartitionedSubscriber) processMessage(
	ctx context.Context,
	topic string,
	row Row,
	tx Tx,
	out chan *message.Message,
	logger watermill.LoggerAdapter,
) (bool, error) {
	if *s.config.AckDeadline != 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, *s.config.AckDeadline)
		defer cancel()
	}

	consumedQuery, err := s.config.OffsetsAdapter.ConsumedMessageQuery(
		ConsumedMessageQueryParams{
			Topic:         topic,
			Row:           row,
			ConsumerGroup: s.config.ConsumerGroup,
			ConsumerULID:  s.consumerIdBytes,
		},
	)
	if err != nil {
		return false, fmt.Errorf("could not get consumed message query: %w", err)
	}
	if !consumedQuery.IsZero() {
		logger.Trace("Executing query to confirm message consumed", watermill.LogFields{
			"query":      consumedQuery.Args,
			"query_args": sqlArgsToLog(consumedQuery.Args),
		})

		_, err := tx.ExecContext(ctx, consumedQuery.Query, consumedQuery.Args...)
		if err != nil {
			return false, fmt.Errorf("cannot send consumed query: %w", err)
		}

		logger.Trace("Executed query to confirm message consumed", nil)
	}

	logger = logger.With(watermill.LogFields{
		"msg_uuid": row.Msg.UUID,
	})
	logger.Trace("Received message", nil)

	msgCtx := setTxToContext(ctx, tx)

	return s.sendMessage(msgCtx, row.Msg, out, logger), nil
}

// sendMessage sends a message on the output channel and waits for ack/nack.
func (s *PartitionedSubscriber) sendMessage(
	ctx context.Context,
	msg *message.Message,
	out chan *message.Message,
	logger watermill.LoggerAdapter,
) (acked bool) {
	msgCtx, cancel := context.WithCancel(ctx)
	msg.SetContext(msgCtx)
	defer cancel()

ResendLoop:
	for {
		select {
		case out <- msg:

		case <-s.closing:
			logger.Info("Discarding queued message, subscriber closing", nil)
			return false

		case <-ctx.Done():
			logger.Info("Discarding queued message, context canceled", nil)
			return false
		}

		select {
		case <-msg.Acked():
			logger.Debug("Message acked by subscriber", nil)
			return true

		case <-msg.Nacked():
			//message nacked, try resending
			logger.Debug("Message nacked, resending", nil)
			msg = msg.Copy()
			msg.SetContext(msgCtx)

			if s.config.ResendInterval != 0 {
				time.Sleep(s.config.ResendInterval)
			}

			continue ResendLoop

		case <-s.closing:
			logger.Info("Discarding queued message, subscriber closing", nil)
			return false

		case <-ctx.Done():
			logger.Info("Discarding queued message, context canceled", nil)
			return false
		}
	}
}

func (s *PartitionedSubscriber) Close() error {
	if !atomic.CompareAndSwapUint32(&s.closed, 0, 1) {
		return nil
	}

	close(s.closing)
	s.subscribeWg.Wait()

	return nil
}

func (s *PartitionedSubscriber) SubscribeInitialize(topic string) error {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second*60)
	defer cancel()

	return initializeSchema(
		ctx,
		topic,
		s.logger,
		s.db,
		s.config.SchemaAdapter,
		s.config.OffsetsAdapter,
	)
}
