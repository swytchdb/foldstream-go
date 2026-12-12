package foldstream

import (
	"context"
	"net/http"
	"strconv"
	"time"
)

// SeriesConfig uses whole durations such as "5s", "1m", "24h" or "30d".
// Set ActivityFrequency for a forward window, or Rollups for longer history.
type SeriesConfig struct {
	Interval          string       `json:"interval"`
	Retention         string       `json:"retention"`
	ActivityFrequency string       `json:"activity_frequency,omitempty"`
	Rollups           []Resolution `json:"rollups,omitempty"`
}
type Resolution struct {
	Interval  string `json:"interval"`
	Retention string `json:"retention"`
}
type SeriesPoint struct {
	Start int64   `json:"start"` // UTC Unix milliseconds
	Value float64 `json:"value"`
}
type SeriesResult struct {
	Interval string        `json:"interval"`
	Points   []SeriesPoint `json:"points"`
}

// Series reads intervals overlapping [from,to). An empty interval selects the finest available resolution.
func (c *Client) Series(ctx context.Context, ref AggregateRef, from, to time.Time, interval string) (*SeriesResult, error) {
	q := Query{Aggregates: []AggregateRef{ref}}
	if _, err := q.chunks(); err != nil {
		return nil, err
	}
	v := q.values()
	v.Set("from", strconv.FormatInt(from.UnixMilli(), 10))
	v.Set("to", strconv.FormatInt(to.UnixMilli(), 10))
	if interval != "" {
		v.Set("interval", interval)
	}
	var out SeriesResult
	if _, err := c.call(ctx, http.MethodGet, c.projectURL("/results/series", v), nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}
