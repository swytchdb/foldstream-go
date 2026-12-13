# Foldstream Go SDK

Build real-time analytics into your applications. Foldstream collects events, computes aggregates and conversion
funnels, and delivers live results to your application.

The Go SDK sends events from your server, manages aggregates and funnels, reads their results, and streams those results
as they change. It also issues the scoped tokens a browser needs to read results directly.

## Installation

```sh
go get github.com/swytchdb/foldstream-go
```

The package is named `foldstream`. It has no dependencies outside the standard library and requires Go 1.23 or later.

## Quickstart

Create a free project in the [Foldstream console](https://console.foldstream.tech) and obtain its slug and a backend key from
project settings.

```sh
export FOLDSTREAM_PROJECT=my-shop
export FOLDSTREAM_KEY=your-backend-key
```

Create a client, define an aggregate that counts purchases, and send an event:

```go
package main

import (
	"context"
	"fmt"
	"log"

	foldstream "github.com/swytchdb/foldstream-go"
)

func main() {
	client, err := foldstream.New()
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
	fmt.Println("Aggregate ID:", purchases.ID)

	err = client.Track(ctx, "purchase", foldstream.Properties{
		"order_id": "order-123",
		"value":    49.99,
		"currency": "EUR",
	})
	if err != nil {
		log.Fatal(err)
	}
}
```

Save the aggregate ID in your application configuration. Create definitions during setup rather than on every request.

Follow the aggregate to receive its current value and each later change:

```go
for count, err := range client.Aggregate(purchases.ID).Stream(ctx) {
if err != nil {
return err
}
fmt.Println("Purchases:", count)
}
```

Events are processed asynchronously. The first value may arrive before the event you just sent has been counted.

## The client

`foldstream.New` reads `FOLDSTREAM_PROJECT` and `FOLDSTREAM_KEY`. Options override them:

```go
client, err := foldstream.New(
foldstream.WithProject("my-shop"),
foldstream.WithKey(os.Getenv("MY_FOLDSTREAM_KEY")),
)
```

| Option                           | Purpose                                                                   |
|----------------------------------|---------------------------------------------------------------------------|
| `WithProject`                    | The project's slug                                                        |
| `WithKey`                        | A backend key of that project                                             |
| `WithHTTPClient`                 | The `*http.Client` requests are sent with                                 |
| `WithTimeout`                    | The limit for a call whose context has no deadline; 30 seconds by default |
| `WithAPIURL`, `WithCollectorURL` | Other hosts, such as a local stack                                        |
| `WithErrorHandler`               | A function told about failures no call returns                            |

A client is safe for concurrent use. Create one and share it. A backend key authorizes access to every result and
definition in its project: keep it on your server.

Every method that talks to Foldstream takes a `context.Context`.

## Collecting events

```go
err := client.Track(ctx, "page_view", foldstream.Properties{"path": "/pricing"})
```

An event consists of a name and optional properties. A property value is a string, a number, a boolean, a `time.Time`, a
`fmt.Stringer`, or a slice of those. Values are transmitted as text; times use RFC 3339. Nil values are omitted. The
property names `event` and `eid` are reserved.

Fields used as aggregate breakouts or funnel discriminators must have exactly one value per event.

### Event identity and delivery

The SDK generates an event ID and reuses it when retrying delivery. To identify a business event across separate calls
or processes, supply your own stable ID:

```go
err := client.Track(ctx, "purchase",
foldstream.Properties{"order_id": "order-123", "value": 49.99, "shop_id": 42},
foldstream.WithID("purchase:order-123"),
)
```

Repeated submissions of the same event ID within the approximately ten-minute deduplication window are counted once.

`Track` blocks until the collector has taken the request, retrying transient failures up to twice. A nil error indicates
that the request was accepted, not that the event was admitted or processed: an event for an unknown project, or for a
project that has used its plan's events, is dropped later without an error.

To keep delivery out of a request's way, call `Track` in a goroutine with a context that outlives the request. The SDK
does not queue events.

## Aggregates

Aggregates compute numeric results from incoming events. Define them in the console or with `client.Aggregates`.

| Method                     | Description                                            |
|----------------------------|--------------------------------------------------------|
| `foldstream.Count`         | Count event occurrences or values of a specified field |
| `foldstream.CountDistinct` | Count distinct values of a field                       |
| `foldstream.Sum`           | Sum an integer or decimal field                        |

For field-based aggregates, declare the field type (`foldstream.String`, `Integer`, `Decimal`, or `Boolean`). A sum
requires an integer or decimal field.

```go
revenue, err := client.Aggregates.Create(ctx, foldstream.AggregateParams{
Name:   "Revenue",
Event:  "purchase",
Method: foldstream.Sum,
Field:  "value",
Type:   foldstream.Decimal,
})
```

Read an aggregate using the ID returned when it was created:

```go
total, err := client.Aggregate(revenue.ID).Read(ctx)
```

Values are `float64`.

### Breakouts

A breakout calculates a separate result for each combination of property values. Use breakouts to provide
customer-specific, product-specific or device-specific analytics from a single definition.

```go
shopRevenue, err := client.Aggregates.Create(ctx, foldstream.AggregateParams{
Name:     "Revenue by shop",
Event:    "purchase",
Field:    "value",
Type:     foldstream.Decimal,
Method:   foldstream.Sum,
Breakout: []string{"shop_id"},
})

total, err := client.Aggregate(shopRevenue.ID, 42).Read(ctx)
```

Definitions support up to five breakout fields, subject to your plan. Supply values in the order in which the fields
were defined. Breakout values are compared as text, and the SDK handles encoding. A combination no event has carried yet
reads as 0.

### List breakout combinations

Use a backend key to read recorded combinations and their current values in pages.

```go
page, err := client.Aggregates.Breakouts(ctx, shopRevenue.ID, "")
```

Each row lists the breakout values in field order. Pass the returned cursor as the last argument to fetch the next page, even after an empty page. Stop when the cursor is `"0"`.

### Stream all combinations

Subscribe once to receive each recorded combination and subsequent new or changed rows. Use the complete ordered tuple as the row key and replace the value on each update. A reconnect can repeat rows.

```go
for row, err := range client.StreamBreakouts(ctx, shopRevenue.ID) {
    if err != nil {
        return err
    }
    fmt.Println(row.Breakout, row.Value)
}
```

For browser access, use `TokenParams.Breakouts` on the server only when the viewer may see **every current and future combination**. Exact grants stay scoped to their original rows. The SDK token handler rejects aggregate-wide requests by default. Enable `AllowBreakouts` only when your authorization callback validates these grants.

### Managing definitions

```go
aggregates, err := client.Aggregates.List(ctx)
err = client.Aggregates.Delete(ctx, revenue.ID)
```

Aggregate definitions are immutable. Deleting an aggregate removes its results and fails with `foldstream.ErrConflict`
while a funnel references it.

Creation is subject to plan allowances. Field-based aggregates can receive historical values through backfill; the
definition's `Backfilling` field says whether that is still pending.

## Funnels

Funnels measure progression through an ordered sequence of events. Each step references aggregate results, and
discriminator fields identify the entity progressing through the funnel.

```go
conversion, err := client.Funnels.Create(ctx, foldstream.FunnelParams{
Name:           "Shop 42 conversion",
Discriminators: []string{"user_id"},
Steps: []foldstream.FunnelStep{
foldstream.Step(time.Hour, foldstream.Ref(views.ID, 42)),
foldstream.Step(7*24*time.Hour, foldstream.Ref(purchases.ID, 42)),
},
})
```

Submit events with the same discriminator value to associate them with the same journey:

```go
client.Track(ctx, "product_view", foldstream.Properties{"shop_id": 42, "user_id": "user-123"})
client.Track(ctx, "purchase", foldstream.Properties{"shop_id": 42, "user_id": "user-123"})
```

Read the funnel by ID:

```go
completions, err := client.Funnel(conversion.ID).Read(ctx)
```

The result is a `[]int64` with one completion count per step, in definition order. Each step has a time window of whole
seconds, up to 28 days. Pass several references to `foldstream.Step` to let a step match any of several aggregate
results.

## Funnel templates

Define a conversion funnel once and instantiate it for each customer, shop, or other entity. A template declares
parameters corresponding to breakout fields and leaves those values empty in its steps.

```go
template, err := client.Funnels.Create(ctx, foldstream.FunnelParams{
Name:           "Shop conversion",
Discriminators: []string{"user_id"},
Parameters:     []string{"shop_id"},
Steps: []foldstream.FunnelStep{
foldstream.Step(time.Hour, foldstream.Ref(views.ID, "")),
foldstream.Step(7*24*time.Hour, foldstream.Ref(purchases.ID, "")),
},
})

instance, created, err := client.Funnels.Instantiate(ctx, template.ID, map[string]any{"shop_id": 42})

completions, err := client.Funnel(instance.ID).Read(ctx)
```

Instantiating the same template with the same parameter values returns the same instance ID; `created` reports whether
the call created it.

Templates consume a funnel allowance; their instances do not. Each instance has its own completion counts. Read and
stream the instance ID, not the template ID.

```go
funnels, err := client.Funnels.List(ctx)

err = client.Funnels.Delete(ctx, instance.ID) // Delete one instance
err = client.Funnels.Delete(ctx, template.ID) // Delete the template and all remaining instances
```

Funnels and templates are immutable.

## Reading and streaming results

### Read once

```go
results, err := client.Read(ctx, foldstream.Query{
Aggregates: []foldstream.AggregateRef{foldstream.Ref(shopRevenueID, 42)},
Funnels:    []string{conversionInstanceID},
})

revenue, ok := results.Value(shopRevenueID, 42)
steps, ok := results.Funnel(conversionInstanceID)
```

### Stream

`Stream` returns an iterator. It yields once every requested result has arrived, and again each time any of them
changes. Each `Results` is the complete picture at that moment.

```go
for results, err := range client.Stream(ctx, query) {
if err != nil {
return err
}
revenue, _ := results.Value(shopRevenueID, 42)
steps, _ := results.Funnel(conversionInstanceID)
render(revenue, steps)
}
```

`client.Aggregate(id, breakout...).Stream(ctx)` and `client.Funnel(id).Stream(ctx)` follow a single result.

A stream ends when its context does, yielding the context's error last, or when the loop breaks. It reconnects
automatically and keeps the most recent values during interruptions; those interruptions are reported to
`WithErrorHandler`, not to the loop. A stream ends with an error only when retrying cannot help, such as a revoked key
or an unknown aggregate.

Updates represent current aggregate and funnel values, observed about once a second, not a notification for every
ingested event.

Each `Stream` call opens its own connection, with up to 100 results per connection. To watch many results, put them in
one query.

## Secure browser access

Browser tokens grant temporary access to specific aggregate results and funnel instances, for pages that read results
with the [JavaScript SDK](https://github.com/swytchdb/foldstream-js). Your application determines which results each
authenticated user may access.

### Issue a scoped token

```go
token, err := client.MintToken(ctx, foldstream.TokenParams{
Aggregates: []foldstream.AggregateRef{foldstream.Ref(shopRevenueID, authorizedShopID)},
Funnels:    []string{authorizedFunnelInstanceID},
ExpiresIn:  15 * time.Minute,
})
```

Write the token to the response as JSON. The default lifetime is 15 minutes; the maximum is one hour.

### Token endpoint

`TokenHandler` is an `http.Handler` for the endpoint a page's `tokenUrl` points at. It reads the scope the page requests
and calls your authorization function before issuing a token.

```go
mux.Handle("POST /api/foldstream-token", &foldstream.TokenHandler{
Client: client,
Authorize: func (r *http.Request, requested foldstream.Query) (foldstream.Query, error) {
access, ok := dashboardAccess(r) // your session and your data
if !ok {
return foldstream.Query{}, foldstream.ErrForbidden
}
return foldstream.Query{
Aggregates: []foldstream.AggregateRef{foldstream.Ref(shopRevenueID, access.ShopID)},
Funnels:    []string{access.FunnelInstanceID},
}, nil
},
})
```

`Authorize` returns the scope to issue. Return `requested` to approve exactly what the page asked for, but only after
validating every aggregate ID, its complete breakout combination, and every funnel ID. Authentication alone does not
establish access to a result. Return `foldstream.ErrForbidden` to deny.

### Seeding a page

A `Results` marshals to the JSON the JavaScript SDK accepts as its `initial` option, so a page can render values the
server has already read. Only serialize results the current user is authorized to see.

## Errors

Every failure is a `*foldstream.Error` with `Code`, `Status`, `Message`, and, for refused input, a message per field in
`Fields`.

```go
_, err := client.Aggregates.Create(ctx, params)
if errors.Is(err, foldstream.ErrForbidden) {
// the plan allows no more aggregates
}

var e *foldstream.Error
if errors.As(err, &e) {
log.Print(e.Code, e.Status, e.Message, e.Fields)
}
```

| Sentinel          | Code           | HTTP status | Meaning                                                     |
|-------------------|----------------|-------------|-------------------------------------------------------------|
| `ErrNetwork`      | `network`      | 0           | Network or transport failure, or a context that ended first |
| `ErrConfig`       | `config`       | 0           | Invalid SDK configuration, such as a missing key            |
| `ErrBadRequest`   | `bad_request`  | 400         | Malformed request                                           |
| `ErrUnauthorized` | `unauthorized` | 401         | Missing or invalid credentials                              |
| `ErrForbidden`    | `forbidden`    | 403         | Insufficient permissions or plan allowance                  |
| `ErrNotFound`     | `not_found`    | 404         | Resource not found                                          |
| `ErrConflict`     | `conflict`     | 409         | Operation conflicts with current resource state             |
| `ErrInvalid`      | `invalid`      | 422         | Input validation failed, at the API or before sending       |
| `ErrServer`       | `server`       | 5xx         | Server error                                                |

An error caused by a context wraps the context's error, so `errors.Is(err, context.DeadlineExceeded)` also holds.

## API specification

The [OpenAPI specification](openapi/foldstream.v1.yaml) describes the developer API and event collector this SDK is
built from.

## Development

```sh
go vet ./...
go test -race ./...
```

The tests run against local fake servers. To also run the integration test against a real project, which creates and
then deletes an aggregate and a funnel:

```sh
FOLDSTREAM_INTEGRATION=1 FOLDSTREAM_PROJECT=my-shop FOLDSTREAM_KEY=your-backend-key go test -run TestIntegration ./...
```

Set `FOLDSTREAM_API_URL` and `FOLDSTREAM_COLLECTOR_URL` to point it at another stack.

## License

MIT. See [LICENSE](LICENSE).

## Time series and presence

Current reads and streams show the current UTC interval. A 25-second activity window at five-second resolution includes the current interval and the next five. Use distinct visitor IDs for presence. For longer history, replace the activity window with rollups, each with a larger interval and longer retention. Range reads return up to 10,000 points with start times in Unix milliseconds.

```go
series := &foldstream.SeriesConfig{Interval: "5s", Retention: "1h", ActivityFrequency: "25s"}
// Pass series as AggregateParams.Series when creating a count_distinct aggregate.
points, err := client.Series(ctx, foldstream.Ref("active"), time.Now().Add(-time.Minute), time.Now(), "5s")
```
