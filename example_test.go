package foldstream_test

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"time"

	foldstream "github.com/swytchdb/foldstream-go"
)

func Example() {
	client, err := foldstream.New() // FOLDSTREAM_PROJECT and FOLDSTREAM_KEY
	if err != nil {
		log.Fatal(err)
	}
	ctx := context.Background()

	purchases, err := client.Aggregates.Create(ctx, foldstream.AggregateParams{
		Name:  "Purchases",
		Event: "purchase",
	})
	if err != nil {
		log.Fatal(err)
	}

	err = client.Track(ctx, "purchase", foldstream.Properties{
		"order_id": "order-123",
		"value":    49.99,
		"currency": "EUR",
	})
	if err != nil {
		log.Fatal(err)
	}

	count, err := client.Aggregate(purchases.ID).Read(ctx)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("Purchases:", count)
}

func ExampleClient_Track() {
	client, _ := foldstream.New()

	// A stable ID makes the event the same event however often it is sent.
	err := client.Track(context.Background(), "purchase",
		foldstream.Properties{"order_id": "order-123", "value": 49.99, "shop_id": 42},
		foldstream.WithID("purchase:order-123"),
	)
	if err != nil {
		log.Print(err)
	}
}

func ExampleAggregatesService_Create() {
	client, _ := foldstream.New()
	ctx := context.Background()

	revenue, err := client.Aggregates.Create(ctx, foldstream.AggregateParams{
		Name:     "Revenue by shop",
		Event:    "purchase",
		Field:    "value",
		Type:     foldstream.Decimal,
		Method:   foldstream.Sum,
		Breakout: []string{"shop_id"},
	})
	if err != nil {
		log.Fatal(err)
	}

	total, err := client.Aggregate(revenue.ID, 42).Read(ctx) // shop 42
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(total)
}

func ExampleAggregatesService_Delete() {
	client, _ := foldstream.New()

	err := client.Aggregates.Delete(context.Background(), "revenue")
	if errors.Is(err, foldstream.ErrConflict) {
		fmt.Println("a funnel still uses it:", err)
	}
}

func ExampleFunnelsService_Create() {
	client, _ := foldstream.New()
	ctx := context.Background()

	checkout, err := client.Funnels.Create(ctx, foldstream.FunnelParams{
		Name:           "Shop 42 conversion",
		Discriminators: []string{"user_id"},
		Steps: []foldstream.FunnelStep{
			foldstream.Step(time.Hour, foldstream.Ref("views", 42)),
			foldstream.Step(7*24*time.Hour, foldstream.Ref("purchases", 42)),
		},
	})
	if err != nil {
		log.Fatal(err)
	}

	completions, err := client.Funnel(checkout.ID).Read(ctx)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(completions) // one count per step
}

func ExampleFunnelsService_Instantiate() {
	client, _ := foldstream.New()
	ctx := context.Background()

	// A template leaves the value of each parameter empty in its steps.
	template, err := client.Funnels.Create(ctx, foldstream.FunnelParams{
		Name:           "Shop conversion",
		Discriminators: []string{"user_id"},
		Parameters:     []string{"shop_id"},
		Steps: []foldstream.FunnelStep{
			foldstream.Step(time.Hour, foldstream.Ref("views", "")),
			foldstream.Step(7*24*time.Hour, foldstream.Ref("purchases", "")),
		},
	})
	if err != nil {
		log.Fatal(err)
	}

	instance, _, err := client.Funnels.Instantiate(ctx, template.ID, map[string]any{"shop_id": 42})
	if err != nil {
		log.Fatal(err)
	}
	completions, err := client.Funnel(instance.ID).Read(ctx)
	fmt.Println(completions, err)
}

func ExampleClient_Read() {
	client, _ := foldstream.New()

	results, err := client.Read(context.Background(), foldstream.Query{
		Aggregates: []foldstream.AggregateRef{foldstream.Ref("revenue", 42)},
		Funnels:    []string{"checkout"},
	})
	if err != nil {
		log.Fatal(err)
	}
	revenue, _ := results.Value("revenue", 42)
	steps, _ := results.Funnel("checkout")
	fmt.Println(revenue, steps)
}

func ExampleClient_Stream() {
	client, _ := foldstream.New()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel() // ends the stream

	query := foldstream.Query{
		Aggregates: []foldstream.AggregateRef{foldstream.Ref("revenue", 42)},
		Funnels:    []string{"checkout"},
	}
	for results, err := range client.Stream(ctx, query) {
		if err != nil {
			log.Print(err)
			return
		}
		revenue, _ := results.Value("revenue", 42)
		steps, _ := results.Funnel("checkout")
		fmt.Println(revenue, steps)
	}
}

func ExampleLiveAggregate_Stream() {
	client, _ := foldstream.New()

	for revenue, err := range client.Aggregate("revenue", 42).Stream(context.Background()) {
		if err != nil {
			log.Print(err)
			return
		}
		fmt.Println("Revenue:", revenue)
	}
}

func ExampleTokenHandler() {
	client, _ := foldstream.New()

	// shopOf stands for your own session handling.
	shopOf := func(r *http.Request) (id int, ok bool) { return 42, true }

	http.Handle("POST /api/foldstream-token", &foldstream.TokenHandler{
		Client: client,
		Authorize: func(r *http.Request, requested foldstream.Query) (foldstream.Query, error) {
			shop, ok := shopOf(r)
			if !ok {
				return foldstream.Query{}, foldstream.ErrForbidden
			}
			// Whatever the page asked for, this user reads their own shop's revenue and nothing else.
			return foldstream.Query{
				Aggregates: []foldstream.AggregateRef{foldstream.Ref("revenue", shop)},
			}, nil
		},
	})
}
