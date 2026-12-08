package foldstream

import (
	"context"
	"crypto/rand"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"time"
)

// trackAttempts is how many times Track sends an event before giving up.
const trackAttempts = 3

// Properties are what an event carries besides its name. A value is a string, a number, a boolean, a time.Time, a
// fmt.Stringer, or a slice of those for a property with several values. Everything is sent as text, times in
// RFC 3339. Nil values are left out. The names "event" and "eid" are reserved.
//
// A field used as an aggregate's breakout or a funnel's discriminator must have exactly one value per event.
type Properties map[string]any

// TrackOption changes how one event is sent.
type TrackOption func(*trackConfig)

type trackConfig struct{ id string }

// WithID gives the event an identity of your choosing, such as "purchase:order-123". Events sent with the same ID
// within about ten minutes are counted once, however many calls or processes send them. Without it Track makes up
// an ID, which it reuses only for its own retries.
func WithID(id string) TrackOption { return func(c *trackConfig) { c.id = id } }

// Track sends one event. It needs no backend key.
//
// Track returns once the collector has taken the request, retrying a failed delivery twice with the same event ID
// so that a retry is never a second event. The collector accepts without looking: an event is admitted and
// processed afterwards, so a nil error does not mean the event was counted, and a result read straight after may
// not include it yet.
//
// Track blocks for the request. To keep it out of a request's way, call it in a goroutine with a context that
// outlives the request.
func (c *Client) Track(ctx context.Context, event string, properties Properties, opts ...TrackOption) error {
	if event == "" {
		return invalidError("an event needs a name")
	}
	var cfg trackConfig
	for _, opt := range opts {
		opt(&cfg)
	}
	query := url.Values{"event": {event}}
	for name, value := range properties {
		if name == "event" || name == "eid" {
			return invalidError("the property name %q is reserved", name)
		}
		values, err := formatValues(value)
		if err != nil {
			return invalidError("property %q: %v", name, err)
		}
		if len(values) > 0 {
			query[name] = values
		}
	}
	if cfg.id == "" {
		cfg.id = newEventID()
	}
	query.Set("eid", cfg.id)
	target := c.collectorURL + "/" + c.project + "/?" + query.Encode()

	ctx, cancel := c.withTimeout(ctx)
	defer cancel()
	var err error
	for attempt := range trackAttempts {
		if attempt > 0 {
			if !sleep(ctx, c.trackBackoff<<(attempt-1)) {
				break
			}
		}
		var e *Error
		if e = c.collect(ctx, target); e == nil {
			return nil
		}
		if err = e; !e.temporary() || ctx.Err() != nil {
			break
		}
	}
	return err
}

func (c *Client) collect(ctx context.Context, target string) *Error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return &Error{Code: CodeConfig, Message: "the request cannot be built", Err: err}
	}
	req.Header.Set("User-Agent", userAgent)
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return networkError(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return responseError(resp)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	return nil
}

// newEventID returns a random UUID (version 4).
func newEventID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

// sleep waits for d and reports whether it did, as opposed to ctx ending first.
func sleep(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}
