package spanner_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/dxrlabs/chassis/broker"
	outboxspanner "github.com/dxrlabs/chassis/outbox/spanner"
)

type fakeStore struct {
	mu        sync.Mutex
	pending   []outboxspanner.Record
	published []string
	inbox     map[string]bool
}

func (s *fakeStore) ClaimPending(_ context.Context, limit int, _ time.Duration) ([]outboxspanner.Record, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.pending) == 0 {
		return nil, nil
	}
	n := min(limit, len(s.pending))
	out := append([]outboxspanner.Record(nil), s.pending[:n]...)
	s.pending = s.pending[n:]
	return out, nil
}

func (s *fakeStore) MarkPublished(_ context.Context, partitionKey, outboxID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.published = append(s.published, partitionKey+"/"+outboxID)
	return nil
}

func (s *fakeStore) TryClaimInbox(_ context.Context, messageID string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.inbox == nil {
		s.inbox = map[string]bool{}
	}
	if s.inbox[messageID] {
		return false, nil
	}
	s.inbox[messageID] = true
	return true, nil
}

type fakeMsgPub struct {
	mu      sync.Mutex
	failIDs map[string]bool
	msgs    []broker.Message
}

func (p *fakeMsgPub) Publish(_ context.Context, msg broker.Message) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.failIDs[msg.Attributes["id"]] {
		return errors.New("transient publish error")
	}
	p.msgs = append(p.msgs, msg)
	return nil
}

func TestRelay_forwardsAttributesAndContinuesOnError(t *testing.T) {
	t.Parallel()

	store := &fakeStore{
		pending: []outboxspanner.Record{
			{
				PartitionKey: "inst-1",
				OutboxID:     "o-1",
				Subject:      "events.a",
				Payload:      []byte(`{"n":1}`),
				Attributes:   map[string]string{"id": "fail-me"},
				OrderingKey:  "inst-1",
			},
			{
				PartitionKey: "inst-2",
				OutboxID:     "o-2",
				Subject:      "events.b",
				Payload:      []byte(`{"n":2}`),
				Attributes:   map[string]string{"id": "ok-2", "rail": "ach"},
				OrderingKey:  "inst-2",
			},
		},
	}
	pub := &fakeMsgPub{failIDs: map[string]bool{"fail-me": true}}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))

	_, cleanup, err := outboxspanner.NewRelay(store, pub, log,
		outboxspanner.WithPollInterval(15*time.Millisecond),
		outboxspanner.WithBatchSize(10),
	)
	if err != nil {
		t.Fatalf("NewRelay: %v", err)
	}
	defer cleanup()

	deadline := time.Now().Add(2 * time.Second)
	for {
		store.mu.Lock()
		n := len(store.published)
		store.mu.Unlock()
		if n == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("relay did not publish second message after first failed")
		}
		time.Sleep(15 * time.Millisecond)
	}

	pub.mu.Lock()
	defer pub.mu.Unlock()
	if len(pub.msgs) != 1 {
		t.Fatalf("msgs = %d, want 1", len(pub.msgs))
	}
	if pub.msgs[0].OrderingKey != "inst-2" || pub.msgs[0].Attributes["rail"] != "ach" {
		t.Fatalf("unexpected msg metadata: %+v", pub.msgs[0])
	}
}

func TestInboxHandler_deduplicates(t *testing.T) {
	t.Parallel()

	store := &fakeStore{}
	calls := 0
	h := outboxspanner.InboxHandler(store,
		func(subject string, payload []byte) string { return subject + ":" + string(payload) },
		func(context.Context, string, []byte) error {
			calls++
			return nil
		},
	)

	if err := h(context.Background(), "t", []byte("1")); err != nil {
		t.Fatalf("first: %v", err)
	}
	if err := h(context.Background(), "t", []byte("1")); err != nil {
		t.Fatalf("second: %v", err)
	}
	if calls != 1 {
		t.Fatalf("calls = %d, want 1", calls)
	}
}

func TestNewStore_validatesInputs(t *testing.T) {
	t.Parallel()
	if _, err := outboxspanner.NewStore(nil); err == nil {
		t.Fatal("expected error for nil client")
	}
}
