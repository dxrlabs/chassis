package outbox

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/dxrlabs/chassis/broker"
)

const releaseTimeout = 5 * time.Second

// InboxReleaser gives up a claim so that a redelivered message is handled again.
// It is separate from Store so that existing Store implementations still compile.
type InboxReleaser interface {
	ReleaseInbox(ctx context.Context, messageID string) error
}

// TxHandler processes a message inside the transaction that records it as handled.
type TxHandler func(ctx context.Context, tx *sql.Tx, subject string, payload []byte) error

// InboxTxHandler records the message and runs handler in one transaction, so
// the message counts as handled only if the handler's writes through tx commit.
// Prefer it over InboxHandler when the handler writes to the same database.
// The handler must not commit or roll back tx, and must use tx rather than the
// *sql.DB: with a pool of one connection, a second one would wait forever.
func InboxTxHandler(store *SQLStore, messageID func(subject string, payload []byte) string, handler TxHandler) broker.Handler {
	return func(ctx context.Context, subject string, payload []byte) error {
		tx, err := store.db.BeginTx(ctx, nil)
		if err != nil {
			return fmt.Errorf("outbox: begin inbox transaction: %w", err)
		}
		defer func() { _ = tx.Rollback() }()

		claimed, err := store.claimInbox(ctx, tx, messageID(subject, payload))
		if err != nil {
			return fmt.Errorf("outbox: claim inbox: %w", err)
		}
		if !claimed {
			return nil
		}
		if err := handler(ctx, tx, subject, payload); err != nil {
			return err
		}
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("outbox: commit inbox transaction: %w", err)
		}
		return nil
	}
}

// InboxHandler wraps handler with idempotent inbox claiming.
// messageID must be a stable idempotency key (e.g. strconv of outbox id, or producer hash).
// If the id was already claimed, the handler is skipped and nil is returned.
//
// If handler fails or panics, the claim is released so that a redelivery runs
// it again. This needs a Store that implements InboxReleaser, as SQLStore does.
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
	if err := releaser.ReleaseInbox(ctx, messageID); err != nil {
		return fmt.Errorf("outbox: release inbox claim: %w", err)
	}
	return nil
}
