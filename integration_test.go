package foldstream

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"
)

// TestIntegration runs against a real Foldstream when FOLDSTREAM_INTEGRATION=1. It reads FOLDSTREAM_PROJECT and
// FOLDSTREAM_KEY, and FOLDSTREAM_API_URL and FOLDSTREAM_COLLECTOR_URL for anything but production (the local
// stack is http://localhost:18081 and http://localhost:18080). It creates an aggregate and a funnel, which count
// toward the project's plan, and deletes them when it ends.
func TestIntegration(t *testing.T) {
	if os.Getenv("FOLDSTREAM_INTEGRATION") != "1" {
		t.Skip("set FOLDSTREAM_INTEGRATION=1 to run against a real project")
	}
	var opts []Option
	if u := os.Getenv("FOLDSTREAM_API_URL"); u != "" {
		opts = append(opts, WithAPIURL(u))
	}
	if u := os.Getenv("FOLDSTREAM_COLLECTOR_URL"); u != "" {
		opts = append(opts, WithCollectorURL(u))
	}
	client, err := New(opts...)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	event := "go_sdk_test_" + newEventID()[:8]
	aggregate, err := client.Aggregates.Create(ctx, AggregateParams{
		Name: "Go SDK integration test", Event: event, Breakout: []string{"shop_id"},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := client.Aggregates.Delete(context.Background(), aggregate.ID); err != nil {
			t.Errorf("delete aggregate %s: %v", aggregate.ID, err)
		}
	})

	funnel, err := client.Funnels.Create(ctx, FunnelParams{
		Name:           "Go SDK integration test",
		Discriminators: []string{"user_id"},
		Steps: []FunnelStep{
			Step(time.Hour, Ref(aggregate.ID, 42)),
			Step(time.Hour, Ref(aggregate.ID, 43)),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	// Cleanups run last in, first out: the funnel goes before the aggregate it names.
	t.Cleanup(func() {
		if err := client.Funnels.Delete(context.Background(), funnel.ID); err != nil {
			t.Errorf("delete funnel %s: %v", funnel.ID, err)
		}
	})
	if err := client.Aggregates.Delete(ctx, aggregate.ID); !errors.Is(err, ErrConflict) {
		t.Errorf("deleting an aggregate a funnel names: %v, want a conflict", err)
	}

	if v, err := client.Aggregate(aggregate.ID, 42).Read(ctx); err != nil || v != 0 {
		t.Fatalf("a new aggregate reads %v, %v", v, err)
	}
	if _, err := client.MintToken(ctx, TokenParams{
		Aggregates: []AggregateRef{Ref(aggregate.ID, 42)}, Funnels: []string{funnel.ID},
	}); err != nil {
		t.Errorf("MintToken: %v", err)
	}

	if err := client.Track(ctx, event, Properties{"shop_id": 42, "user_id": "u1"}); err != nil {
		t.Fatal(err)
	}
	for value, err := range client.Aggregate(aggregate.ID, 42).Stream(ctx) {
		if err != nil {
			t.Fatalf("the stream ended before the event was counted: %v", err)
		}
		if value == 1 {
			break
		}
	}
	completions, err := client.Funnel(funnel.ID).Read(ctx)
	if err != nil || len(completions) != 2 {
		t.Errorf("the funnel reads %v, %v", completions, err)
	}
}
