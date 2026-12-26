package outbox_test

import (
	"context"
	"database/sql"
	"errors"
	"testing"

	"github.com/dxrlabs/chassis/outbox"
)

var errHandler = errors.New("handler failed")

func fixedID(string, []byte) string { return "msg-1" }

func newInboxStore(t *testing.T) (*sql.DB, *outbox.SQLStore) {
	t.Helper()
	db := openSQLite(t)
	store, err := outbox.NewSQLStore(db, outbox.DialectSQLite)
	if err != nil {
		t.Fatal(err)
	}
	return db, store
}

func TestInboxHandler_retriesAfterFailure(t *testing.T) {
	t.Parallel()
	_, store := newInboxStore(t)
	ctx, cancel := context.WithCancel(context.Background())
	calls := 0
	h := outbox.InboxHandler(store, fixedID, func(context.Context, string, []byte) error {
		calls++
		if calls == 1 {
			cancel() // The claim must be released even when the caller has given up.
			return errHandler
		}
		return nil
	})

	if err := h(ctx, "s", nil); !errors.Is(err, errHandler) {
		t.Fatalf("first delivery = %v, want the handler's error", err)
	}
	for range 2 {
		if err := h(context.Background(), "s", nil); err != nil {
			t.Fatalf("redelivery: %v", err)
		}
	}
	if calls != 2 {
		t.Fatalf("handler ran %d times, want 2: one failure and one success", calls)
	}
}

func TestInboxHandler_releasesClaimOnPanic(t *testing.T) {
	t.Parallel()
	_, store := newInboxStore(t)
	h := outbox.InboxHandler(store, fixedID, func(context.Context, string, []byte) error { panic("boom") })
	func() {
		defer func() {
			if recover() == nil {
				t.Error("the panic was swallowed")
			}
		}()
		_ = h(context.Background(), "s", nil)
	}()

	claimed, err := store.TryClaimInbox(context.Background(), "msg-1")
	if err != nil {
		t.Fatal(err)
	}
	if !claimed {
		t.Fatal("a panic left the message marked as handled")
	}
}

func TestInboxTxHandler(t *testing.T) {
	t.Parallel()
	db, store := newInboxStore(t)
	ctx := context.Background()
	calls := 0
	h := outbox.InboxTxHandler(store, fixedID, func(ctx context.Context, tx *sql.Tx, _ string, _ []byte) error {
		calls++
		if err := outbox.InsertOutboxTx(ctx, tx, outbox.DialectSQLite, "effect", []byte("x")); err != nil {
			return err
		}
		if calls == 1 {
			return errHandler
		}
		return nil
	})
	effects := func() (n int) {
		t.Helper()
		if err := db.QueryRow(`SELECT COUNT(*) FROM chassis_outbox`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}

	if err := h(ctx, "s", nil); !errors.Is(err, errHandler) {
		t.Fatalf("first delivery = %v, want the handler's error", err)
	}
	if n := effects(); n != 0 {
		t.Fatalf("a failed handler left %d writes", n)
	}
	for range 2 {
		if err := h(ctx, "s", nil); err != nil {
			t.Fatalf("redelivery: %v", err)
		}
	}
	if n := effects(); calls != 2 || n != 1 {
		t.Fatalf("handler ran %d times with %d writes, want 2 runs and 1 write", calls, n)
	}
}
