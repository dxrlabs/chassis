package spanner_test

import (
	"context"
	"errors"
	"os"
	"testing"

	gspanner "cloud.google.com/go/spanner"
	"cloud.google.com/go/spanner/spannertest"
	"cloud.google.com/go/spanner/spansql"
	outboxspanner "github.com/dxrlabs/chassis/outbox/spanner"
)

var errHandler = errors.New("handler failed")

func fixedID(string, []byte) string { return "msg-1" }

func TestInboxHandlers_retryAfterFailure(t *testing.T) {
	client, store := newInMemoryStore(t)
	ctx := context.Background()

	t.Run("InboxHandler", func(t *testing.T) {
		calls := 0
		h := outboxspanner.InboxHandler(store, func(string, []byte) string { return "plain" },
			func(context.Context, string, []byte) error {
				calls++
				if calls == 1 {
					return errHandler
				}
				return nil
			})
		if err := h(ctx, "s", nil); !errors.Is(err, errHandler) {
			t.Fatalf("first delivery = %v, want the handler's error", err)
		}
		for range 2 {
			if err := h(ctx, "s", nil); err != nil {
				t.Fatalf("redelivery: %v", err)
			}
		}
		if calls != 2 {
			t.Fatalf("handler ran %d times, want 2", calls)
		}
	})

	t.Run("InboxTxHandler", func(t *testing.T) {
		calls := 0
		h := outboxspanner.InboxTxHandler(store, fixedID,
			func(_ context.Context, tx *gspanner.ReadWriteTransaction, _ string, _ []byte) error {
				calls++
				if _, err := store.InsertTx(tx, outboxspanner.Record{Subject: "effect", Payload: []byte("x")}); err != nil {
					return err
				}
				if calls == 1 {
					return errHandler
				}
				return nil
			})
		if err := h(ctx, "s", nil); !errors.Is(err, errHandler) {
			t.Fatalf("first delivery = %v, want the handler's error", err)
		}
		if n := countOutbox(t, client); n != 0 {
			t.Fatalf("a failed handler left %d writes", n)
		}
		for range 2 {
			if err := h(ctx, "s", nil); err != nil {
				t.Fatalf("redelivery: %v", err)
			}
		}
		if n := countOutbox(t, client); calls != 2 || n != 1 {
			t.Fatalf("handler ran %d times with %d writes, want 2 runs and 1 write", calls, n)
		}
	})
}

func newInMemoryStore(t *testing.T) (*gspanner.Client, *outboxspanner.SpannerStore) {
	t.Helper()
	srv, err := spannertest.NewServer("localhost:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(srv.Close)
	schema, err := os.ReadFile("schema/spanner.sql")
	if err != nil {
		t.Fatal(err)
	}
	ddl, err := spansql.ParseDDL("spanner.sql", string(schema))
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.UpdateDDL(ddl); err != nil {
		t.Fatal(err)
	}

	t.Setenv("SPANNER_EMULATOR_HOST", srv.Addr)
	client, err := gspanner.NewClient(context.Background(), "projects/p/instances/i/databases/d")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	store, err := outboxspanner.NewStore(client)
	if err != nil {
		t.Fatal(err)
	}
	return client, store
}

func countOutbox(t *testing.T, client *gspanner.Client) int {
	t.Helper()
	n := 0
	if err := client.Single().Read(context.Background(), "chassis_outbox", gspanner.AllKeys(), []string{"outbox_id"}).
		Do(func(*gspanner.Row) error { n++; return nil }); err != nil {
		t.Fatal(err)
	}
	return n
}
