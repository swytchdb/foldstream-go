package foldstream

import (
	"context"
	"net/http"
	"net/url"
	"time"
)

// AggregateMethod is how an aggregate turns events into a number.
type AggregateMethod string

const (
	// Count counts the event's occurrences, or with a field the values of that field.
	Count AggregateMethod = "count"
	// CountDistinct counts the distinct values of a field.
	CountDistinct AggregateMethod = "count_distinct"
	// Sum adds up an integer or decimal field.
	Sum AggregateMethod = "sum"
)

// FieldType is the type declared for a field an aggregate reads. It is never inferred.
type FieldType string

const (
	String  FieldType = "string"
	Integer FieldType = "integer"
	Decimal FieldType = "decimal"
	Boolean FieldType = "boolean"
)

// AggregateParams defines a new aggregate.
type AggregateParams struct {
	Series *SeriesConfig `json:"series,omitempty"`
	// Name is for people; at most 100 characters.
	Name string `json:"name"`
	// Event is the event counted. Names match exactly.
	Event string `json:"event"`
	// Field is the event's property to count, add up or count the distinct values of. Without it the aggregate
	// counts the event's occurrences.
	Field string `json:"field,omitempty"`
	// Type says what Field holds. Sum needs Integer or Decimal.
	Type FieldType `json:"type,omitempty"`
	// Method is Count when left empty.
	Method AggregateMethod `json:"method"`
	// Breakout lists up to five fields, such as "shop_id". The aggregate then has one value per combination of
	// their values, and counts only events that carry each of them exactly once.
	Breakout []string `json:"breakout,omitempty"`
}

// Aggregate is an aggregate's definition.
type Aggregate struct {
	Series   *SeriesConfig   `json:"series,omitempty"`
	ID       string          `json:"id"`
	Name     string          `json:"name"`
	Event    string          `json:"event"`
	Field    string          `json:"field,omitempty"`
	Type     FieldType       `json:"type,omitempty"`
	Method   AggregateMethod `json:"method"`
	Breakout []string        `json:"breakout,omitempty"`
	// Expression is the definition in one line, such as "sum(purchase.value) by shop_id".
	Expression string `json:"expression"`
	// Backfilling says the events from before the aggregate was created have not been added to its value yet.
	Backfilling bool `json:"backfilling"`
	// Combinations is how many combinations of breakout values hold a value; only with a breakout.
	Combinations int64     `json:"combinations,omitempty"`
	CreatedAt    time.Time `json:"created_at"`
	// CreatedBy is the console user who created it, or 0 for a backend key.
	CreatedBy int64 `json:"created_by"`
}

// AggregatesService manages a project's aggregate definitions. Reach it as Client.Aggregates.
type AggregatesService struct{ client *Client }

// List returns every aggregate of the project, oldest first.
func (s *AggregatesService) List(ctx context.Context) ([]Aggregate, error) {
	var out []Aggregate
	if _, err := s.client.call(ctx, http.MethodGet, s.client.projectURL("/aggregates", nil), nil, &out); err != nil {
		return nil, err
	}
	return out, nil
}

// BreakoutRow holds one combination in definition order and its current value.
type BreakoutRow struct {
	Breakout []string `json:"breakout"`
	Value    float64  `json:"value"`
}

// BreakoutPage is one page of recorded combinations.
type BreakoutPage struct {
	Rows   []BreakoutRow `json:"rows"`
	Cursor string        `json:"cursor"`
}

// Breakouts lists one page of combinations. Start with an empty cursor and
// pass back each page's Cursor until it is "0", even if Rows is empty.
func (s *AggregatesService) Breakouts(ctx context.Context, id, cursor string) (*BreakoutPage, error) {
	if id == "" {
		return nil, invalidError("name the aggregate to enumerate")
	}
	q := url.Values{}
	if cursor != "" {
		q.Set("cursor", cursor)
	}
	var out BreakoutPage
	path := "/aggregates/" + url.PathEscape(id) + "/breakouts"
	if _, err := s.client.call(ctx, http.MethodGet, s.client.projectURL(path, q), nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// Create defines an aggregate. It counts from now on; for an aggregate of a field, the events from before are
// added some time later, and Backfilling is true until then. An aggregate cannot be changed afterwards, only
// deleted.
//
// What is created counts toward the organization's plan: ErrForbidden means the plan allows no more aggregates.
// ErrConflict means others were changing the organization at the same moment, and the call can be made again.
func (s *AggregatesService) Create(ctx context.Context, params AggregateParams) (*Aggregate, error) {
	if params.Method == "" {
		params.Method = Count
	}
	var out Aggregate
	if _, err := s.client.call(ctx, http.MethodPost, s.client.projectURL("/aggregates", nil), params, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// Delete removes an aggregate and discards its value, every combination included. It fails with ErrConflict while
// a funnel's step names the aggregate: delete the funnel first.
func (s *AggregatesService) Delete(ctx context.Context, id string) error {
	if id == "" {
		return invalidError("name the aggregate to delete")
	}
	_, err := s.client.call(ctx, http.MethodDelete, s.client.projectURL("/aggregates/"+url.PathEscape(id), nil), nil, nil)
	return err
}
