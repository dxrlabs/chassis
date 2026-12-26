// Package spanner provides a Cloud Spanner-backed transactional outbox, relay,
// and idempotent inbox using UUID primary keys and optional tenant partitioning.
package spanner

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"time"

	gspanner "cloud.google.com/go/spanner"
	"github.com/dxrlabs/chassis/broker"
	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	defaultOutboxTable     = "chassis_outbox"
	defaultInboxTable      = "chassis_inbox"
	defaultPartitionColumn = "partition_key"
	defaultPartitionValue  = "default"

	defaultPollInterval = time.Second
	defaultBatchSize    = 100
	defaultLease        = 30 * time.Second
	defaultStopTimeout  = 15 * time.Second
	releaseTimeout      = 5 * time.Second
)

// Record is a durable Spanner outbox event awaiting publish.
type Record struct {
	PartitionKey string
	OutboxID     string
	Subject      string
	Payload      []byte
	Attributes   map[string]string
	OrderingKey  string
	CreatedAt    time.Time
}

// Store persists and claims Spanner outbox and inbox rows.
type Store interface {
	ClaimPending(ctx context.Context, limit int, lease time.Duration) ([]Record, error)
	MarkPublished(ctx context.Context, partitionKey, outboxID string) error
	TryClaimInbox(ctx context.Context, messageID string) (claimed bool, err error)
}

// InboxReleaser gives up a claim so that a redelivered message is handled again.
// It is separate from Store so that existing Store implementations still compile.
type InboxReleaser interface {
	ReleaseInbox(ctx context.Context, messageID string) error
}

// StoreOption customizes SpannerStore table and column names.
type StoreOption func(*SpannerStore)

// WithTableName overrides the outbox table name (default "chassis_outbox").
func WithTableName(name string) StoreOption {
	return func(s *SpannerStore) { s.outboxTable = name }
}

// WithInboxTableName overrides the inbox table name (default "chassis_inbox").
func WithInboxTableName(name string) StoreOption {
	return func(s *SpannerStore) { s.inboxTable = name }
}

// WithPartitionColumn overrides the leading partition/tenant key column name
// (default "partition_key"). Multi-tenant apps that interleave the outbox table
// under a tenant table can set this to e.g. "institution_id" or "tenant_id".
func WithPartitionColumn(col string) StoreOption {
	return func(s *SpannerStore) { s.partitionCol = col }
}

// SpannerStore is a Cloud Spanner implementation of Store.
type SpannerStore struct {
	client       *gspanner.Client
	outboxTable  string
	inboxTable   string
	partitionCol string
}

var (
	_ Store         = (*SpannerStore)(nil)
	_ InboxReleaser = (*SpannerStore)(nil)
)

// NewStore builds a SpannerStore using client. Apply the schema migrations before use.
func NewStore(client *gspanner.Client, opts ...StoreOption) (*SpannerStore, error) {
	if client == nil {
		return nil, fmt.Errorf("outbox/spanner: client is required")
	}
	s := &SpannerStore{
		client:       client,
		outboxTable:  defaultOutboxTable,
		inboxTable:   defaultInboxTable,
		partitionCol: defaultPartitionColumn,
	}
	for _, opt := range opts {
		opt(s)
	}
	if !validIdentifier(s.outboxTable) {
		return nil, fmt.Errorf("outbox/spanner: invalid outbox table name %q", s.outboxTable)
	}
	if !validIdentifier(s.inboxTable) {
		return nil, fmt.Errorf("outbox/spanner: invalid inbox table name %q", s.inboxTable)
	}
	if !validIdentifier(s.partitionCol) {
		return nil, fmt.Errorf("outbox/spanner: invalid partition column name %q", s.partitionCol)
	}
	return s, nil
}

// InsertTx buffers an outbox insert mutation inside an open Spanner
// ReadWriteTransaction so business writes and outbox events commit atomically.
// Returns the generated (or caller-provided) OutboxID.
func (s *SpannerStore) InsertTx(tx *gspanner.ReadWriteTransaction, rec Record) (string, error) {
	if tx == nil {
		return "", fmt.Errorf("outbox/spanner: transaction is required")
	}
	if rec.Subject == "" {
		return "", fmt.Errorf("outbox/spanner: subject is required")
	}
	if rec.PartitionKey == "" {
		rec.PartitionKey = defaultPartitionValue
	}
	if rec.OutboxID == "" {
		rec.OutboxID = uuid.NewString()
	}

	var attrs gspanner.NullString
	if len(rec.Attributes) > 0 {
		raw, err := json.Marshal(rec.Attributes)
		if err != nil {
			return "", fmt.Errorf("outbox/spanner: marshal attributes: %w", err)
		}
		attrs = gspanner.NullString{StringVal: string(raw), Valid: true}
	}

	var ordering gspanner.NullString
	if rec.OrderingKey != "" {
		ordering = gspanner.NullString{StringVal: rec.OrderingKey, Valid: true}
	}

	cols := []string{
		s.partitionCol,
		"outbox_id",
		"subject",
		"payload",
		"attributes",
		"ordering_key",
		"created_at",
		"attempts",
	}
	vals := []any{
		rec.PartitionKey,
		rec.OutboxID,
		rec.Subject,
		rec.Payload,
		attrs,
		ordering,
		gspanner.CommitTimestamp,
		int64(0),
	}
	if err := tx.BufferWrite([]*gspanner.Mutation{
		gspanner.Insert(s.outboxTable, cols, vals),
	}); err != nil {
		return "", fmt.Errorf("outbox/spanner: buffer insert: %w", err)
	}
	return rec.OutboxID, nil
}

// InsertOutbox inserts a single outbox row in its own transaction.
// Prefer InsertTx when committing alongside business data.
func (s *SpannerStore) InsertOutbox(ctx context.Context, rec Record) (string, error) {
	var id string
	_, err := s.client.ReadWriteTransaction(ctx, func(_ context.Context, tx *gspanner.ReadWriteTransaction) error {
		var err error
		id, err = s.InsertTx(tx, rec)
		return err
	})
	if err != nil {
		return "", err
	}
	return id, nil
}

// ClaimPending atomically leases up to limit unpublished rows for lease duration.
func (s *SpannerStore) ClaimPending(ctx context.Context, limit int, lease time.Duration) ([]Record, error) {
	if limit <= 0 {
		limit = 1
	}
	if lease <= 0 {
		lease = defaultLease
	}

	var claimed []Record
	_, err := s.client.ReadWriteTransaction(ctx, func(ctx context.Context, tx *gspanner.ReadWriteTransaction) error {
		claimed = nil
		now := time.Now().UTC()
		lockedUntil := now.Add(lease)

		stmt := gspanner.Statement{
			SQL: fmt.Sprintf(`
SELECT %s, outbox_id, subject, payload, attributes, ordering_key, created_at, attempts
FROM %s
WHERE published_at IS NULL
  AND (locked_until IS NULL OR locked_until < @now)
ORDER BY created_at ASC
LIMIT @limit`, s.partitionCol, s.outboxTable),
			Params: map[string]any{
				"now":   now,
				"limit": int64(limit),
			},
		}

		iter := tx.Query(ctx, stmt)
		defer iter.Stop()

		var muts []*gspanner.Mutation
		if err := iter.Do(func(row *gspanner.Row) error {
			var (
				rec      Record
				attrs    gspanner.NullString
				ordering gspanner.NullString
				attempts int64
			)
			if err := row.Columns(
				&rec.PartitionKey,
				&rec.OutboxID,
				&rec.Subject,
				&rec.Payload,
				&attrs,
				&ordering,
				&rec.CreatedAt,
				&attempts,
			); err != nil {
				return err
			}
			if attrs.Valid && attrs.StringVal != "" {
				var m map[string]string
				if err := json.Unmarshal([]byte(attrs.StringVal), &m); err != nil {
					return fmt.Errorf("outbox/spanner: unmarshal attributes for %s: %w", rec.OutboxID, err)
				}
				rec.Attributes = m
			}
			if ordering.Valid {
				rec.OrderingKey = ordering.StringVal
			}
			claimed = append(claimed, rec)
			muts = append(muts, gspanner.Update(
				s.outboxTable,
				[]string{s.partitionCol, "outbox_id", "locked_until", "attempts"},
				[]any{rec.PartitionKey, rec.OutboxID, lockedUntil, attempts + 1},
			))
			return nil
		}); err != nil {
			return err
		}

		if len(muts) == 0 {
			return nil
		}
		return tx.BufferWrite(muts)
	})
	if err != nil {
		return nil, fmt.Errorf("outbox/spanner: claim pending: %w", err)
	}
	return claimed, nil
}

// MarkPublished records commit-timestamp completion for a single claimed outbox row.
func (s *SpannerStore) MarkPublished(ctx context.Context, partitionKey, outboxID string) error {
	if partitionKey == "" {
		partitionKey = defaultPartitionValue
	}
	_, err := s.client.Apply(ctx, []*gspanner.Mutation{
		gspanner.Update(
			s.outboxTable,
			[]string{s.partitionCol, "outbox_id", "published_at", "locked_until"},
			[]any{partitionKey, outboxID, gspanner.CommitTimestamp, gspanner.NullTime{}},
		),
	})
	if err != nil {
		return fmt.Errorf("outbox/spanner: mark published %s/%s: %w", partitionKey, outboxID, err)
	}
	return nil
}

// TryClaimInbox inserts messageID into the inbox table. Returns (true, nil) if
// this call claimed it, or (false, nil) if messageID was already processed.
func (s *SpannerStore) TryClaimInbox(ctx context.Context, messageID string) (bool, error) {
	if messageID == "" {
		return false, fmt.Errorf("outbox/spanner: messageID is required")
	}
	_, err := s.client.Apply(ctx, []*gspanner.Mutation{s.inboxInsert(messageID)})
	if err != nil {
		if status.Code(err) == codes.AlreadyExists {
			return false, nil
		}
		return false, fmt.Errorf("outbox/spanner: claim inbox %s: %w", messageID, err)
	}
	return true, nil
}

func (s *SpannerStore) inboxInsert(messageID string) *gspanner.Mutation {
	return gspanner.Insert(
		s.inboxTable,
		[]string{"message_id", "received_at"},
		[]any{messageID, gspanner.CommitTimestamp},
	)
}

// ReleaseInbox deletes a claim. Releasing an unclaimed id is not an error.
func (s *SpannerStore) ReleaseInbox(ctx context.Context, messageID string) error {
	_, err := s.client.Apply(ctx, []*gspanner.Mutation{
		gspanner.Delete(s.inboxTable, gspanner.Key{messageID}),
	})
	if err != nil {
		return fmt.Errorf("outbox/spanner: release inbox %s: %w", messageID, err)
	}
	return nil
}

// Relay polls a Spanner outbox Store and publishes via broker.Publisher.
type Relay struct {
	store     Store
	pub       broker.Publisher
	log       *slog.Logger
	interval  time.Duration
	batch     int
	lease     time.Duration
	id        string
	parentCtx context.Context

	cancel context.CancelFunc
	done   chan struct{}
}

// RelayOption customizes Relay behavior.
type RelayOption func(*Relay)

// WithPollInterval sets how often pending rows are claimed (default 1s).
func WithPollInterval(d time.Duration) RelayOption {
	return func(r *Relay) { r.interval = d }
}

// WithBatchSize sets max rows claimed per poll (default 100).
func WithBatchSize(n int) RelayOption {
	return func(r *Relay) { r.batch = n }
}

// WithLease sets how long a claimed row stays locked before retry (default 30s).
func WithLease(d time.Duration) RelayOption {
	return func(r *Relay) { r.lease = d }
}

// WithRelayID sets an identifier for logs (defaults to hostname).
func WithRelayID(id string) RelayOption {
	return func(r *Relay) { r.id = id }
}

// WithContext binds the relay background loop to parent.
func WithContext(parent context.Context) RelayOption {
	return func(r *Relay) { r.parentCtx = parent }
}

// NewRelay starts a background outbox poller. Cleanup cancels and waits for drain.
func NewRelay(store Store, pub broker.Publisher, log *slog.Logger, opts ...RelayOption) (*Relay, func(), error) {
	if store == nil {
		return nil, nil, fmt.Errorf("outbox/spanner: store is required")
	}
	if pub == nil {
		return nil, nil, fmt.Errorf("outbox/spanner: publisher is required")
	}
	if log == nil {
		log = slog.Default()
	}

	host, _ := os.Hostname()
	r := &Relay{
		store:     store,
		pub:       pub,
		log:       log.With("component", "outbox/spanner"),
		interval:  defaultPollInterval,
		batch:     defaultBatchSize,
		lease:     defaultLease,
		id:        host,
		parentCtx: context.Background(),
		done:      make(chan struct{}),
	}
	for _, opt := range opts {
		opt(r)
	}
	if r.parentCtx == nil {
		r.parentCtx = context.Background()
	}
	r.log = r.log.With("relay_id", r.id)

	ctx, cancel := context.WithCancel(r.parentCtx)
	r.cancel = cancel
	go r.loop(ctx)

	cleanup := func() {
		cancel()
		select {
		case <-r.done:
			r.log.Info("relay stopped")
		case <-time.After(defaultStopTimeout):
			r.log.Warn("relay stop timed out")
		}
	}
	return r, cleanup, nil
}

func (r *Relay) loop(ctx context.Context) {
	defer close(r.done)
	t := time.NewTicker(r.interval)
	defer t.Stop()
	r.poll(ctx)
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			r.poll(ctx)
		}
	}
}

func (r *Relay) poll(ctx context.Context) {
	for {
		if ctx.Err() != nil {
			return
		}
		msgs, err := r.store.ClaimPending(ctx, r.batch, r.lease)
		if err != nil {
			if ctx.Err() == nil {
				r.log.Error("claim pending", "err", err)
			}
			return
		}
		for _, m := range msgs {
			if ctx.Err() != nil {
				return
			}
			if err := r.publishRecord(ctx, m); err != nil {
				r.log.Error("publish", "partition", m.PartitionKey, "id", m.OutboxID, "subject", m.Subject, "err", err)
				continue
			}
			if err := r.store.MarkPublished(ctx, m.PartitionKey, m.OutboxID); err != nil {
				r.log.Error("mark published", "partition", m.PartitionKey, "id", m.OutboxID, "err", err)
				continue
			}
		}
		if len(msgs) < r.batch {
			return
		}
	}
}

func (r *Relay) publishRecord(ctx context.Context, m Record) error {
	return r.pub.Publish(ctx, broker.Message{
		Subject:     m.Subject,
		Payload:     m.Payload,
		Attributes:  m.Attributes,
		OrderingKey: m.OrderingKey,
	})
}

// TxHandler processes a message inside the transaction that records it as handled.
type TxHandler func(ctx context.Context, tx *gspanner.ReadWriteTransaction, subject string, payload []byte) error

// InboxTxHandler records the message and runs handler in one transaction, so
// the message counts as handled only if the handler's writes through tx commit.
// Prefer it over InboxHandler when the handler writes to the same database.
// Spanner reruns the handler when it aborts the transaction, so effects outside
// tx may happen more than once.
func InboxTxHandler(store *SpannerStore, messageID func(subject string, payload []byte) string, handler TxHandler) broker.Handler {
	return func(ctx context.Context, subject string, payload []byte) error {
		id := messageID(subject, payload)
		if id == "" {
			return fmt.Errorf("outbox/spanner: messageID is required")
		}
		_, err := store.client.ReadWriteTransaction(ctx, func(ctx context.Context, tx *gspanner.ReadWriteTransaction) error {
			_, err := tx.ReadRow(ctx, store.inboxTable, gspanner.Key{id}, []string{"message_id"})
			if err == nil {
				return nil
			}
			if gspanner.ErrCode(err) != codes.NotFound {
				return fmt.Errorf("outbox/spanner: read inbox %s: %w", id, err)
			}
			if err := tx.BufferWrite([]*gspanner.Mutation{store.inboxInsert(id)}); err != nil {
				return fmt.Errorf("outbox/spanner: claim inbox %s: %w", id, err)
			}
			return handler(ctx, tx, subject, payload)
		})
		return err
	}
}

// InboxHandler wraps handler with Spanner-backed idempotent inbox claiming.
// messageID must be a stable idempotency key.
// If the id was already claimed, the handler is skipped and nil is returned.
//
// If handler fails or panics, the claim is released so that a redelivery runs
// it again. This needs a Store that implements InboxReleaser, as SpannerStore does.
// A process that dies while handler runs cannot release its claim, and that
// message is then skipped; InboxTxHandler does not have this gap.
func InboxHandler(store Store, messageID func(subject string, payload []byte) string, handler broker.Handler) broker.Handler {
	return func(ctx context.Context, subject string, payload []byte) (err error) {
		id := messageID(subject, payload)
		claimed, err := store.TryClaimInbox(ctx, id)
		if err != nil {
			return err
		}
		if !claimed {
			return nil
		}

		handled := false
		defer func() {
			if handled {
				return
			}
			if releaseErr := releaseInbox(ctx, store, id); releaseErr != nil {
				err = errors.Join(err, releaseErr)
			}
		}()
		if err := handler(ctx, subject, payload); err != nil {
			return err
		}
		handled = true
		return nil
	}
}

// releaseInbox ignores cancellation of ctx, which is often why the handler failed.
func releaseInbox(ctx context.Context, store Store, messageID string) error {
	releaser, ok := store.(InboxReleaser)
	if !ok {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), releaseTimeout)
	defer cancel()
	return releaser.ReleaseInbox(ctx, messageID)
}

func validIdentifier(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		isLetter := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_'
		isDigit := c >= '0' && c <= '9'
		if i == 0 && !isLetter {
			return false
		}
		if !isLetter && !isDigit {
			return false
		}
	}
	return true
}
