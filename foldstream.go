// Package foldstream is the Go client for Foldstream: it sends events, manages a project's aggregates and funnels,
// reads their results, and streams those results as they change.
//
// A Client holds a project's slug and one of its backend keys, so it belongs on a server:
//
//	client, err := foldstream.New() // FOLDSTREAM_PROJECT and FOLDSTREAM_KEY
//	if err != nil {
//		return err
//	}
//
//	err = client.Track(ctx, "purchase", foldstream.Properties{"value": 49.99, "shop_id": 42})
//
//	revenue, err := client.Aggregate("revenue", 42).Read(ctx)
//
// Every method that talks to Foldstream takes a context. A call whose context has no deadline is given the client's
// timeout (30 seconds unless WithTimeout says otherwise); a stream has no timeout and ends when its context does.
//
// Errors are *Error values. Compare them with the sentinels, as in errors.Is(err, foldstream.ErrNotFound), or take
// one apart with errors.As to read its status and per-field messages.
package foldstream

import (
	"net/http"
	"os"
	"regexp"
	"strings"
	"time"
)

const (
	defaultAPIURL       = "https://api.foldstream.tech"
	defaultCollectorURL = "https://events.foldstream.tech"
	defaultTimeout      = 30 * time.Second

	// maxPerRequest is how many aggregates and funnels, counted together, one request to the API may name.
	maxPerRequest = 100
)

var slugPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{1,61}[a-z0-9]$`)

// Client talks to Foldstream on behalf of one project. Make one with New and share it: a Client is safe for use by
// several goroutines at once.
type Client struct {
	// Aggregates manages the project's aggregate definitions.
	Aggregates *AggregatesService
	// Funnels manages the project's funnels, funnel templates and their instances.
	Funnels *FunnelsService

	project      string
	key          string
	apiURL       string
	collectorURL string
	httpClient   *http.Client
	timeout      time.Duration
	onError      func(error)

	// Overridden by tests.
	trackBackoff     time.Duration
	streamBackoffMax time.Duration
	streamIdle       time.Duration
}

// Option configures a Client.
type Option func(*Client)

// WithProject names the project by its slug. Without it New reads the FOLDSTREAM_PROJECT environment variable.
func WithProject(slug string) Option { return func(c *Client) { c.project = slug } }

// WithKey supplies one of the project's backend keys (fsk_…), from its Settings page in the console. Without it New
// reads the FOLDSTREAM_KEY environment variable. A client with no key can still send events.
func WithKey(key string) Option { return func(c *Client) { c.key = key } }

// WithHTTPClient makes the client send its requests with hc. A Timeout set on hc also ends streams, which then
// reconnect; prefer WithTimeout.
func WithHTTPClient(hc *http.Client) Option { return func(c *Client) { c.httpClient = hc } }

// WithTimeout bounds each call whose context has no deadline of its own. Zero or less leaves such calls unbounded.
// Streams are never bounded by it.
func WithTimeout(d time.Duration) Option { return func(c *Client) { c.timeout = d } }

// WithAPIURL points the client at another API, such as http://localhost:18081 in local development.
func WithAPIURL(url string) Option { return func(c *Client) { c.apiURL = url } }

// WithCollectorURL points the client at another event collector, such as http://localhost:18080 in local
// development.
func WithCollectorURL(url string) Option { return func(c *Client) { c.collectorURL = url } }

// WithErrorHandler is told about failures that no call returns: a stream that lost its connection and is about to
// reconnect, and a token handler that could not mint. It may be called from several goroutines at once.
func WithErrorHandler(fn func(error)) Option { return func(c *Client) { c.onError = fn } }

// New makes a client. The project's slug is required, from WithProject or FOLDSTREAM_PROJECT.
func New(opts ...Option) (*Client, error) {
	c := &Client{
		project:          os.Getenv("FOLDSTREAM_PROJECT"),
		key:              os.Getenv("FOLDSTREAM_KEY"),
		apiURL:           defaultAPIURL,
		collectorURL:     defaultCollectorURL,
		timeout:          defaultTimeout,
		trackBackoff:     200 * time.Millisecond,
		streamBackoffMax: 30 * time.Second,
		streamIdle:       60 * time.Second,
	}
	for _, opt := range opts {
		opt(c)
	}
	if c.project == "" {
		return nil, configError("no project: pass WithProject or set FOLDSTREAM_PROJECT")
	}
	if !slugPattern.MatchString(c.project) {
		return nil, configError("%q is not a project slug", c.project)
	}
	if c.httpClient == nil {
		c.httpClient = &http.Client{}
	}
	c.apiURL = strings.TrimRight(c.apiURL, "/")
	c.collectorURL = strings.TrimRight(c.collectorURL, "/")
	if c.apiURL == "" || c.collectorURL == "" {
		return nil, configError("the API and collector URLs cannot be empty")
	}
	c.Aggregates = &AggregatesService{c}
	c.Funnels = &FunnelsService{c}
	return c, nil
}

// Project returns the slug of the project the client talks to.
func (c *Client) Project() string { return c.project }

func (c *Client) report(err error) {
	if c.onError != nil && err != nil {
		c.onError(err)
	}
}
