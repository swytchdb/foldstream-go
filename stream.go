package foldstream

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"iter"
	"math/rand/v2"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

// defaultStreamRetry is how long to wait before reconnecting until the server says otherwise.
const defaultStreamRetry = 3 * time.Second

// streamBatch is what a connection tells the stream's consumer at once: the results the server sent together, or
// the error that ended the connection for good.
type streamBatch struct {
	err  error
	msgs []streamMsg
}

// streamMsg is one result as a stream reports it.
type streamMsg struct {
	funnel      bool
	ref         AggregateRef
	value       float64
	id          string
	completions []int64
}

// Stream follows the results q names. It yields their current values once all of them have arrived, and then a new
// Results each time any of them changes. Every Results is the whole picture at that moment, not only what changed, and is never
// modified afterwards. Foldstream observes results about once a second, so an update is an observation: several
// events may be behind one change.
//
//	for results, err := range client.Stream(ctx, query) {
//		if err != nil {
//			return err
//		}
//		revenue, _ := results.Value("revenue", 42)
//		...
//	}
//
// The stream ends when ctx does, yielding ctx's error last, or when the loop body breaks. A lost connection is
// not an error: the stream reconnects, keeps the values it had, and tells the client's error handler (see
// WithErrorHandler). It ends with an error only when asking again cannot help, as with a revoked key or an
// aggregate the project does not have.
//
// Each call opens its own connection, or several for a query of more than a hundred results.
func (c *Client) Stream(ctx context.Context, q Query) iter.Seq2[*Results, error] {
	return func(yield func(*Results, error) bool) {
		chunks, err := q.chunks()
		if err != nil {
			yield(nil, err)
			return
		}
		if c.key == "" {
			yield(nil, configError("no backend key: pass WithKey or set FOLDSTREAM_KEY"))
			return
		}
		ctx, cancel := context.WithCancel(ctx)
		var wg sync.WaitGroup
		defer wg.Wait()
		defer cancel()

		// Nothing is shown until every result asked for has arrived, so that the first Results is a whole picture.
		pending := map[string]bool{}
		msgs := make(chan streamBatch, 16)
		for _, chunk := range chunks {
			for _, ref := range chunk.Aggregates {
				pending["a:"+ref.String()] = true
			}
			for _, id := range chunk.Funnels {
				pending["f:"+id] = true
			}
			wg.Add(1)
			go func() {
				defer wg.Done()
				c.follow(ctx, chunk.values(), msgs)
			}()
		}

		state := newResults()
		changed := false
		for {
			var batch streamBatch
			select {
			case <-ctx.Done():
				yield(nil, ctx.Err())
				return
			case batch = <-msgs:
			}
			if batch.err != nil {
				yield(nil, batch.err)
				return
			}
			for _, msg := range batch.msgs {
				if msg.funnel {
					changed = state.setFunnel(msg.id, msg.completions) || changed
					delete(pending, "f:"+msg.id)
				} else {
					changed = state.setAggregate(msg.ref, msg.value) || changed
					delete(pending, "a:"+msg.ref.String())
				}
			}
			if !changed || len(pending) > 0 {
				continue
			}
			changed = false
			if !yield(state.clone(), nil) {
				return
			}
		}
	}
}

// StreamBreakouts yields each recorded combination when connected, then each new
// or changed combination. Reconnecting replays the current rows.
func (c *Client) StreamBreakouts(ctx context.Context, id string) iter.Seq2[BreakoutRow, error] {
	return func(yield func(BreakoutRow, error) bool) {
		if id == "" || strings.ContainsAny(id, ",:") {
			yield(BreakoutRow{}, invalidError("invalid aggregate ID"))
			return
		}
		ctx, cancel := context.WithCancel(ctx)
		done := make(chan struct{})
		msgs := make(chan streamBatch)
		go func() {
			defer close(done)
			c.follow(ctx, url.Values{"breakouts": {id}}, msgs)
		}()
		defer func() { cancel(); <-done }()
		for {
			select {
			case <-ctx.Done():
				yield(BreakoutRow{}, ctx.Err())
				return
			case batch := <-msgs:
				if batch.err != nil {
					yield(BreakoutRow{}, batch.err)
					return
				}
				for _, msg := range batch.msgs {
					if msg.ref.ID == id && !yield(BreakoutRow{Breakout: msg.ref.Breakout, Value: msg.value}, nil) {
						return
					}
				}
			}
		}
	}
}

// follow keeps one connection for q open until ctx ends, reconnecting whenever it is lost. It gives up, with a
// message that says why, only on an error that asking again cannot fix.
func (c *Client) follow(ctx context.Context, q url.Values, msgs chan<- streamBatch) {
	retry := defaultStreamRetry
	failures := 0
	for {
		opened, err := c.connect(ctx, q, msgs, &retry)
		if ctx.Err() != nil {
			return
		}
		var e *Error
		if errors.As(err, &e) && !e.temporary() {
			select {
			case msgs <- streamBatch{err: err}:
			case <-ctx.Done():
			}
			return
		}
		c.report(err)
		if opened {
			failures = 0
		}
		delay := retry << min(failures, 6)
		if delay > c.streamBackoffMax {
			delay = c.streamBackoffMax
		}
		// Spread reconnections out, so that many streams cut off together do not come back together.
		delay = delay/2 + rand.N(delay/2+1)
		failures++
		if !sleep(ctx, delay) {
			return
		}
	}
}

// connect opens one connection and passes on what it sends until it ends. It reports whether the stream opened,
// and updates retry when the server says how long to wait before coming back.
func (c *Client) connect(ctx context.Context, q url.Values, msgs chan<- streamBatch, retry *time.Duration) (bool, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	req, err := c.apiRequest(ctx, http.MethodGet, c.projectURL("/results/stream", q), nil)
	if err != nil {
		return false, err
	}
	req.Header.Set("Accept", "text/event-stream")
	req.Header.Set("Cache-Control", "no-store")

	// The server writes something at least every 25 seconds. A connection that stays silent much longer is dead
	// even if nothing has said so.
	idle := time.AfterFunc(c.streamIdle, cancel)
	defer idle.Stop()

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return false, networkError(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return false, responseError(resp)
	}

	reader := bufio.NewReader(resp.Body)
	var event string
	var data []string
	var batch []streamMsg
	for {
		line, err := reader.ReadString('\n')
		idle.Reset(c.streamIdle)
		if err != nil {
			if errors.Is(err, io.EOF) {
				err = io.ErrUnexpectedEOF
			}
			return true, &Error{Code: CodeNetwork, Message: "the stream was cut off", Err: err}
		}
		line = strings.TrimRight(line, "\r\n")
		if line == "" {
			if event == "expired" {
				return true, nil
			}
			if msg, ok := decodeStreamEvent(event, strings.Join(data, "\n")); ok {
				batch = append(batch, msg)
			}
			event, data = "", nil
			// The server writes the results of one observation together. Pass them on together, once there is
			// nothing more of them to read.
			if len(batch) > 0 && reader.Buffered() == 0 {
				select {
				case msgs <- streamBatch{msgs: batch}:
				case <-ctx.Done():
					return true, nil
				}
				batch = nil
			}
			continue
		}
		if line[0] == ':' {
			continue
		}
		field, value, _ := strings.Cut(line, ":")
		value = strings.TrimPrefix(value, " ")
		switch field {
		case "event":
			event = value
		case "data":
			data = append(data, value)
		case "retry":
			if ms, err := strconv.Atoi(value); err == nil && ms >= 0 {
				*retry = time.Duration(ms) * time.Millisecond
			}
		}
	}
}

// decodeStreamEvent reads one server-sent event. Events of a kind this client does not know are skipped.
func decodeStreamEvent(event, data string) (streamMsg, bool) {
	switch event {
	case "aggregate", "breakout":
		var e struct {
			ID       string   `json:"id"`
			Breakout []string `json:"breakout"`
			Value    float64  `json:"value"`
		}
		if json.Unmarshal([]byte(data), &e) != nil || e.ID == "" {
			return streamMsg{}, false
		}
		return streamMsg{ref: AggregateRef{ID: e.ID, Breakout: e.Breakout}, value: e.Value}, true
	case "funnel":
		var e struct {
			ID          string  `json:"id"`
			Completions []int64 `json:"completions"`
		}
		if json.Unmarshal([]byte(data), &e) != nil || e.ID == "" {
			return streamMsg{}, false
		}
		return streamMsg{funnel: true, id: e.ID, completions: e.Completions}, true
	}
	return streamMsg{}, false
}
