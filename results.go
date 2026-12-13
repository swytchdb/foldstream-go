package foldstream

import (
	"context"
	"encoding/json"
	"iter"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strings"
)

// AggregateRef names one aggregate result: an aggregate by its ID, or, for an aggregate with a breakout, the one
// combination of breakout values to read. An aggregate with a breakout has no single value, so its Breakout holds
// one value per breakout field, in the order the definition lists them.
type AggregateRef struct {
	ID       string
	Breakout []string
}

// Ref names an aggregate result. Breakout values are rendered as text the way Track renders properties, so
// Ref("sold", 42, "eu") names the combination an event with shop_id=42 and region="eu" counts toward.
func Ref(id string, breakout ...any) AggregateRef {
	return AggregateRef{ID: id, Breakout: breakoutValues(breakout)}
}

// String renders the reference the way the HTTP API names it, as in "sold:42:eu", with each breakout value
// escaped as a query component.
func (r AggregateRef) String() string {
	var b strings.Builder
	b.WriteString(r.ID)
	for _, v := range r.Breakout {
		b.WriteByte(':')
		b.WriteString(url.QueryEscape(v))
	}
	return b.String()
}

// ParseRef reads a reference as the HTTP API names it; it is the inverse of AggregateRef.String.
func ParseRef(spec string) (AggregateRef, error) {
	parts := strings.Split(spec, ":")
	ref := AggregateRef{ID: parts[0]}
	if ref.ID == "" {
		return ref, invalidError("%q names no aggregate", spec)
	}
	for _, part := range parts[1:] {
		v, err := url.QueryUnescape(part)
		if err != nil {
			return ref, invalidError("%q is not readable: each breakout value is escaped as a query component", spec)
		}
		ref.Breakout = append(ref.Breakout, v)
	}
	return ref, nil
}

// Query says which results to read or stream.
type Query struct {
	// Breakouts is for TokenHandler authorization. Use StreamBreakouts to subscribe.
	Breakouts  []string
	Aggregates []AggregateRef
	// Funnels holds funnel IDs. Name an instance of a funnel template by the instance's ID, not the template's.
	Funnels []string
}

// chunks checks the query and splits it into requests the API takes: each result once, at most a hundred a
// request.
func (q Query) chunks() ([]Query, error) {
	if len(q.Breakouts) > 0 {
		return nil, invalidError("use StreamBreakouts to follow all combinations")
	}
	var specs []AggregateRef
	seen := map[string]bool{}
	for _, ref := range q.Aggregates {
		if ref.ID == "" || strings.ContainsAny(ref.ID, ":,") {
			return nil, invalidError("%q is not an aggregate ID", ref.ID)
		}
		if key := ref.String(); !seen[key] {
			seen[key] = true
			specs = append(specs, ref)
		}
	}
	var funnels []string
	seen = map[string]bool{}
	for _, id := range q.Funnels {
		if id == "" || strings.Contains(id, ",") {
			return nil, invalidError("%q is not a funnel ID", id)
		}
		if !seen[id] {
			seen[id] = true
			funnels = append(funnels, id)
		}
	}
	if len(specs)+len(funnels) == 0 {
		return nil, invalidError("name at least one aggregate or funnel")
	}
	var out []Query
	for len(specs)+len(funnels) > 0 {
		var chunk Query
		n := min(len(specs), maxPerRequest)
		chunk.Aggregates, specs = specs[:n], specs[n:]
		n = min(len(funnels), maxPerRequest-n)
		chunk.Funnels, funnels = funnels[:n], funnels[n:]
		out = append(out, chunk)
	}
	return out, nil
}

// values encodes a query that chunks returned as the API's query parameters.
func (q Query) values() url.Values {
	v := url.Values{}
	if len(q.Aggregates) > 0 {
		specs := make([]string, len(q.Aggregates))
		for i, ref := range q.Aggregates {
			specs[i] = ref.String()
		}
		v.Set("ids", strings.Join(specs, ","))
	}
	if len(q.Funnels) > 0 {
		v.Set("funnels", strings.Join(q.Funnels, ","))
	}
	return v
}

// Results is a set of results read together, or a stream's view of them at one moment. It does not change once
// returned.
//
// Results marshals to the JSON the JavaScript SDK takes as its `initial` option, for seeding a page with values
// the server has already read.
type Results struct {
	aggregates map[string]float64
	funnels    map[string][]int64
}

func newResults() *Results {
	return &Results{aggregates: map[string]float64{}, funnels: map[string][]int64{}}
}

// Value returns an aggregate's value, and whether the results hold one. Name a combination of an aggregate with a
// breakout by its values: Value("sold", 42, "eu").
func (r *Results) Value(id string, breakout ...any) (float64, bool) {
	return r.ValueOf(Ref(id, breakout...))
}

// ValueOf is Value for a reference already at hand.
func (r *Results) ValueOf(ref AggregateRef) (float64, bool) {
	v, ok := r.aggregates[ref.String()]
	return v, ok
}

// Funnel returns a funnel's completions, one count per step in the order the steps were configured, and whether
// the results hold them.
func (r *Results) Funnel(id string) ([]int64, bool) {
	c, ok := r.funnels[id]
	return slices.Clone(c), ok
}

// Aggregates iterates over every aggregate value the results hold, in no particular order.
func (r *Results) Aggregates() iter.Seq2[AggregateRef, float64] {
	return func(yield func(AggregateRef, float64) bool) {
		for spec, v := range r.aggregates {
			ref, err := ParseRef(spec)
			if err != nil {
				continue
			}
			if !yield(ref, v) {
				return
			}
		}
	}
}

// Funnels iterates over every funnel's completions the results hold, in no particular order.
func (r *Results) Funnels() iter.Seq2[string, []int64] {
	return func(yield func(string, []int64) bool) {
		for id, c := range r.funnels {
			if !yield(id, slices.Clone(c)) {
				return
			}
		}
	}
}

type resultsJSON struct {
	Aggregates map[string]float64 `json:"aggregates"`
	Funnels    map[string][]int64 `json:"funnels"`
}

// MarshalJSON renders the results as the HTTP API does: aggregates keyed by reference, funnels by ID.
func (r *Results) MarshalJSON() ([]byte, error) {
	out := resultsJSON{Aggregates: r.aggregates, Funnels: r.funnels}
	if out.Aggregates == nil {
		out.Aggregates = map[string]float64{}
	}
	if out.Funnels == nil {
		out.Funnels = map[string][]int64{}
	}
	return json.Marshal(out)
}

// UnmarshalJSON reads results as the HTTP API renders them.
func (r *Results) UnmarshalJSON(data []byte) error {
	var in resultsJSON
	if err := json.Unmarshal(data, &in); err != nil {
		return err
	}
	r.aggregates = make(map[string]float64, len(in.Aggregates))
	for spec, v := range in.Aggregates {
		// Render each key our own way, so that a lookup does not depend on how the server escapes.
		if ref, err := ParseRef(spec); err == nil {
			spec = ref.String()
		}
		r.aggregates[spec] = v
	}
	r.funnels = in.Funnels
	if r.funnels == nil {
		r.funnels = map[string][]int64{}
	}
	return nil
}

func (r *Results) clone() *Results {
	// Completions are replaced whole, never changed in place, so the slices can be shared.
	return &Results{aggregates: maps.Clone(r.aggregates), funnels: maps.Clone(r.funnels)}
}

func (r *Results) merge(other *Results) {
	maps.Copy(r.aggregates, other.aggregates)
	maps.Copy(r.funnels, other.funnels)
}

// setAggregate and setFunnel record a result and report whether it differs from what was held.
func (r *Results) setAggregate(ref AggregateRef, value float64) bool {
	key := ref.String()
	if old, ok := r.aggregates[key]; ok && old == value {
		return false
	}
	r.aggregates[key] = value
	return true
}

func (r *Results) setFunnel(id string, completions []int64) bool {
	if old, ok := r.funnels[id]; ok && slices.Equal(old, completions) {
		return false
	}
	r.funnels[id] = completions
	return true
}

// Read returns the current results of the aggregates and funnels q names. A combination of breakout values that
// no event has carried yet reads as 0. Events are processed after they are sent, so a result may not yet include
// an event tracked a moment ago.
//
// The API takes a hundred results a request; Read sends as many requests as q needs.
func (c *Client) Read(ctx context.Context, q Query) (*Results, error) {
	chunks, err := q.chunks()
	if err != nil {
		return nil, err
	}
	ctx, cancel := c.withTimeout(ctx)
	defer cancel()
	results := newResults()
	for _, chunk := range chunks {
		var part Results
		if _, err := c.call(ctx, http.MethodGet, c.projectURL("/results", chunk.values()), nil, &part); err != nil {
			return nil, err
		}
		results.merge(&part)
	}
	return results, nil
}

// LiveAggregate is one aggregate result, to read once or to follow.
type LiveAggregate struct {
	client *Client
	ref    AggregateRef
}

// Aggregate names one aggregate result of the project. For an aggregate with a breakout, give one value per
// breakout field in the order the definition lists them: client.Aggregate("sold", 42, "eu").
func (c *Client) Aggregate(id string, breakout ...any) *LiveAggregate {
	return &LiveAggregate{client: c, ref: Ref(id, breakout...)}
}

// Ref returns the reference the result is read by, for use in a Query or a token.
func (a *LiveAggregate) Ref() AggregateRef { return a.ref }

// Read returns the aggregate's current value.
func (a *LiveAggregate) Read(ctx context.Context) (float64, error) {
	results, err := a.client.Read(ctx, Query{Aggregates: []AggregateRef{a.ref}})
	if err != nil {
		return 0, err
	}
	v, _ := results.ValueOf(a.ref)
	return v, nil
}

// Stream yields the aggregate's value now and again each time it changes, until ctx ends; see Client.Stream.
func (a *LiveAggregate) Stream(ctx context.Context) iter.Seq2[float64, error] {
	return func(yield func(float64, error) bool) {
		for results, err := range a.client.Stream(ctx, Query{Aggregates: []AggregateRef{a.ref}}) {
			if err != nil {
				yield(0, err)
				return
			}
			if v, ok := results.ValueOf(a.ref); ok && !yield(v, nil) {
				return
			}
		}
	}
}

// LiveFunnel is one funnel's completions, to read once or to follow.
type LiveFunnel struct {
	client *Client
	id     string
}

// Funnel names one funnel of the project, or one instance of a funnel template by the instance's ID.
func (c *Client) Funnel(id string) *LiveFunnel { return &LiveFunnel{client: c, id: id} }

// ID returns the funnel's ID.
func (f *LiveFunnel) ID() string { return f.id }

// Read returns how many times each step has been completed, one count per step in the order the steps were
// configured.
func (f *LiveFunnel) Read(ctx context.Context) ([]int64, error) {
	results, err := f.client.Read(ctx, Query{Funnels: []string{f.id}})
	if err != nil {
		return nil, err
	}
	completions, _ := results.Funnel(f.id)
	return completions, nil
}

// Stream yields the funnel's completions now and again each time any step's count changes, until ctx ends; see
// Client.Stream.
func (f *LiveFunnel) Stream(ctx context.Context) iter.Seq2[[]int64, error] {
	return func(yield func([]int64, error) bool) {
		for results, err := range f.client.Stream(ctx, Query{Funnels: []string{f.id}}) {
			if err != nil {
				yield(nil, err)
				return
			}
			if c, ok := results.Funnel(f.id); ok && !yield(c, nil) {
				return
			}
		}
	}
}
