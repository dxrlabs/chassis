package pubsub

import (
	"context"
	"testing"
	"time"
)

func TestNew_requiresProjectID(t *testing.T) {
	t.Parallel()
	if _, _, err := New(context.Background(), "", nil); err == nil {
		t.Fatal("expected error for empty projectID")
	}
}

func TestClampAckDeadlineSeconds(t *testing.T) {
	t.Parallel()
	cases := []struct {
		in   time.Duration
		want int32
	}{
		{0, 10},
		{5 * time.Second, 10},
		{20 * time.Second, 20},
		{15 * time.Minute, 600},
	}
	for _, tc := range cases {
		if got := clampAckDeadlineSeconds(tc.in); got != tc.want {
			t.Fatalf("clamp(%v) = %d, want %d", tc.in, got, tc.want)
		}
	}
}
