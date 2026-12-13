package foldstream

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// newTestClient returns a client whose API and collector are both handler.
func newTestClient(t *testing.T, handler http.Handler, opts ...Option) *Client {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	base := []Option{
		WithProject("my-shop"), WithKey("fsk_test"), WithAPIURL(server.URL), WithCollectorURL(server.URL),
		WithHTTPClient(server.Client()),
	}
	client, err := New(append(base, opts...)...)
	if err != nil {
		t.Fatal(err)
	}
	client.trackBackoff = time.Millisecond
	client.streamBackoffMax = 5 * time.Millisecond
	return client
}

func writeTestJSON(w http.ResponseWriter, status int, body string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	io.WriteString(w, body)
}

func decodeBody(t *testing.T, r *http.Request) map[string]any {
	t.Helper()
	var body map[string]any
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		t.Errorf("request body: %v", err)
	}
	return body
}

func TestNew(t *testing.T) {
	t.Setenv("FOLDSTREAM_PROJECT", "")
	t.Setenv("FOLDSTREAM_KEY", "")
	if _, err := New(); !errors.Is(err, ErrConfig) {
		t.Errorf("New() without a project: %v, want a config error", err)
	}
	if _, err := New(WithProject("Not A Slug")); !errors.Is(err, ErrConfig) {
		t.Errorf("New() with a bad slug: %v, want a config error", err)
	}
	t.Setenv("FOLDSTREAM_PROJECT", "from-env")
	t.Setenv("FOLDSTREAM_KEY", "fsk_env")
	client, err := New()
	if err != nil {
		t.Fatal(err)
	}
	if client.Project() != "from-env" || client.key != "fsk_env" {
		t.Errorf("New() read project %q and key %q from the environment", client.Project(), client.key)
	}
}

func TestTrack(t *testing.T) {
	var got *http.Request
	client := newTestClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r
		w.WriteHeader(http.StatusNoContent)
	}))
	type shopID int
	var missing *string
	when := time.Date(2026, 12, 8, 10, 30, 0, 0, time.FixedZone("CET", 3600))
	err := client.Track(context.Background(), "purchase", Properties{
		"order_id": "order 123",
		"value":    49.99,
		"big":      float64(1e21),
		"shop_id":  shopID(42),
		"gift":     true,
		"at":       when,
		"tags":     []string{"a", "b"},
		"sizes":    []any{1, "L", nil},
		"none":     nil,
		"missing":  missing,
	}, WithID("purchase:order-123"))
	if err != nil {
		t.Fatal(err)
	}
	if got.Method != http.MethodGet || got.URL.Path != "/my-shop/" {
		t.Errorf("sent %s %s, want GET /my-shop/", got.Method, got.URL.Path)
	}
	if got.Header.Get("Authorization") != "" {
		t.Error("the collector was sent the backend key")
	}
	want := url.Values{
		"event":    {"purchase"},
		"eid":      {"purchase:order-123"},
		"order_id": {"order 123"},
		"value":    {"49.99"},
		"big":      {"1000000000000000000000"},
		"shop_id":  {"42"},
		"gift":     {"true"},
		"at":       {"2026-12-08T09:30:00Z"},
		"tags":     {"a", "b"},
		"sizes":    {"1", "L"},
	}
	if query := got.URL.Query(); !reflect.DeepEqual(query, want) {
		t.Errorf("sent %v\nwant %v", query, want)
	}
}

func TestTrackRefusesBadInput(t *testing.T) {
	client := newTestClient(t, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Error("a refused event was sent")
	}))
	ctx := context.Background()
	for name, call := range map[string]func() error{
		"no name":       func() error { return client.Track(ctx, "", nil) },
		"reserved name": func() error { return client.Track(ctx, "x", Properties{"eid": "1"}) },
		"a map":         func() error { return client.Track(ctx, "x", Properties{"m": map[string]int{}}) },
	} {
		if err := call(); !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: %v, want an invalid error", name, err)
		}
	}
}

func TestTrackRetriesWithTheSameID(t *testing.T) {
	var ids []string
	client := newTestClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ids = append(ids, r.URL.Query().Get("eid"))
		if len(ids) < 3 {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	if err := client.Track(context.Background(), "signup", nil); err != nil {
		t.Fatal(err)
	}
	if len(ids) != 3 || ids[0] == "" || ids[0] != ids[1] || ids[1] != ids[2] {
		t.Errorf("event IDs across attempts: %q, want the same ID three times", ids)
	}

	ids = nil
	client = newTestClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ids = append(ids, r.URL.Query().Get("eid"))
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	if err := client.Track(context.Background(), "signup", nil); !errors.Is(err, ErrServer) || len(ids) != 3 {
		t.Errorf("a collector that keeps failing: %v after %d attempts, want a server error after 3", err, len(ids))
	}

	ids = nil
	client = newTestClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ids = append(ids, r.URL.Query().Get("eid"))
		w.WriteHeader(http.StatusMethodNotAllowed)
	}))
	if err := client.Track(context.Background(), "signup", nil); err == nil || len(ids) != 1 {
		t.Errorf("a refusal: %v after %d attempts, want an error after 1", err, len(ids))
	}
}

func TestRef(t *testing.T) {
	ref := Ref("sold", 42, "a b:c,d", true)
	if got, want := ref.String(), "sold:42:a+b%3Ac%2Cd:true"; got != want {
		t.Errorf("String() = %q, want %q", got, want)
	}
	back, err := ParseRef(ref.String())
	if err != nil || !reflect.DeepEqual(back, ref) {
		t.Errorf("ParseRef(String()) = %v, %v; want %v", back, err, ref)
	}
	if _, err := ParseRef("sold:%zz"); !errors.Is(err, ErrInvalid) {
		t.Errorf("ParseRef of a bad escape: %v", err)
	}
}

func TestRead(t *testing.T) {
	var got *http.Request
	client := newTestClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r
		// The server spells a space as "+"; a client that escaped it as %20 must still find the value.
		writeTestJSON(w, 200, `{"aggregates":{"a":7,"sold:42:big+shop":3.5},"funnels":{"f1":[120,45,9]}}`)
	}))
	results, err := client.Read(context.Background(), Query{
		Aggregates: []AggregateRef{Ref("a"), Ref("sold", 42, "big shop"), Ref("a")},
		Funnels:    []string{"f1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if got.URL.Path != "/v1/projects/my-shop/results" || got.Header.Get("Authorization") != "Bearer fsk_test" {
		t.Errorf("asked %s with %q", got.URL.Path, got.Header.Get("Authorization"))
	}
	if ids := got.URL.Query().Get("ids"); ids != "a,sold:42:big+shop" {
		t.Errorf("ids = %q", ids)
	}
	if funnels := got.URL.Query().Get("funnels"); funnels != "f1" {
		t.Errorf("funnels = %q", funnels)
	}
	if v, ok := results.Value("a"); !ok || v != 7 {
		t.Errorf("Value(a) = %v, %v", v, ok)
	}
	if v, ok := results.Value("sold", 42, "big shop"); !ok || v != 3.5 {
		t.Errorf("Value(sold, 42, big shop) = %v, %v", v, ok)
	}
	if _, ok := results.Value("sold", 43, "big shop"); ok {
		t.Error("Value found a combination that was not read")
	}
	if c, ok := results.Funnel("f1"); !ok || !reflect.DeepEqual(c, []int64{120, 45, 9}) {
		t.Errorf("Funnel(f1) = %v, %v", c, ok)
	}
	encoded, err := json.Marshal(results)
	if err != nil {
		t.Fatal(err)
	}
	if want := `{"aggregates":{"a":7,"sold:42:big+shop":3.5},"funnels":{"f1":[120,45,9]}}`; string(encoded) != want {
		t.Errorf("marshals to %s\nwant %s", encoded, want)
	}
}

func TestReadSplitsLargeQueries(t *testing.T) {
	var requests atomic.Int32
	client := newTestClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		ids := strings.Split(r.URL.Query().Get("ids"), ",")
		funnels := strings.Split(r.URL.Query().Get("funnels"), ",")
		if r.URL.Query().Get("funnels") == "" {
			funnels = nil
		}
		if len(ids)+len(funnels) > 100 {
			t.Errorf("one request named %d results", len(ids)+len(funnels))
		}
		out := map[string]any{"aggregates": map[string]int{}, "funnels": map[string][]int{}}
		for _, id := range ids {
			out["aggregates"].(map[string]int)[id] = 1
		}
		for _, id := range funnels {
			out["funnels"].(map[string][]int)[id] = []int{1}
		}
		json.NewEncoder(w).Encode(out)
	}))
	var q Query
	for i := range 150 {
		q.Aggregates = append(q.Aggregates, Ref("sold", i))
	}
	q.Funnels = []string{"f1", "f2"}
	results, err := client.Read(context.Background(), q)
	if err != nil {
		t.Fatal(err)
	}
	if requests.Load() != 2 {
		t.Errorf("%d requests, want 2", requests.Load())
	}
	count := 0
	for range results.Aggregates() {
		count++
	}
	if _, ok := results.Funnel("f2"); count != 150 || !ok {
		t.Errorf("held %d aggregates and f2=%v, want 150 and true", count, ok)
	}
	if _, err := client.Read(context.Background(), Query{}); !errors.Is(err, ErrInvalid) {
		t.Errorf("an empty query: %v", err)
	}
}

func TestErrors(t *testing.T) {
	for status, want := range map[int]*Error{
		400: ErrBadRequest, 401: ErrUnauthorized, 403: ErrForbidden, 404: ErrNotFound, 409: ErrConflict,
		422: ErrInvalid, 500: ErrServer, 503: ErrServer,
	} {
		client := newTestClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			writeTestJSON(w, status, `{"error":"nope","fields":{"ids":"This project has no aggregate \"x\"."}}`)
		}))
		_, err := client.Aggregate("x").Read(context.Background())
		var e *Error
		if !errors.Is(err, want) || !errors.As(err, &e) {
			t.Errorf("status %d: %v, want %s", status, err, want.Code)
			continue
		}
		if e.Status != status || e.Message != "nope" || e.Fields["ids"] == "" {
			t.Errorf("status %d: %+v", status, e)
		}
		for _, other := range []*Error{ErrNetwork, ErrConfig} {
			if errors.Is(err, other) {
				t.Errorf("status %d also matches %s", status, other.Code)
			}
		}
	}

	client := newTestClient(t, http.NotFoundHandler(), WithKey(""))
	t.Setenv("FOLDSTREAM_KEY", "")
	client.key = ""
	if _, err := client.Aggregates.List(context.Background()); !errors.Is(err, ErrConfig) {
		t.Errorf("a call without a key: %v, want a config error", err)
	}

	client = newTestClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	_, err := client.Funnel("f").Read(ctx)
	if !errors.Is(err, ErrNetwork) || !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("a call that outlives its context: %v", err)
	}
}

func TestAggregates(t *testing.T) {
	const aggregate = `{"id":"rev","name":"Revenue by shop","event":"purchase","field":"value","type":"decimal",
		"method":"sum","breakout":["shop_id"],"expression":"sum(purchase.value) by shop_id","backfilling":true,
		"combinations":3,"created_at":"2026-12-08T01:02:03Z","created_by":0}`
	var created map[string]any
	var deleted string
	client := newTestClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.Path {
		case "GET /v1/projects/my-shop/aggregates":
			writeTestJSON(w, 200, "["+aggregate+"]")
		case "POST /v1/projects/my-shop/aggregates":
			created = decodeBody(t, r)
			writeTestJSON(w, 201, aggregate)
		default:
			deleted = r.Method + " " + r.URL.EscapedPath()
			w.WriteHeader(http.StatusNoContent)
		}
	}))
	ctx := context.Background()

	list, err := client.Aggregates.List(ctx)
	if err != nil || len(list) != 1 {
		t.Fatalf("List() = %v, %v", list, err)
	}
	got := list[0]
	if got.ID != "rev" || got.Method != Sum || got.Type != Decimal || !got.Backfilling || got.Combinations != 3 ||
		!got.CreatedAt.Equal(time.Date(2026, 12, 8, 1, 2, 3, 0, time.UTC)) || got.Breakout[0] != "shop_id" {
		t.Errorf("List()[0] = %+v", got)
	}

	if _, err := client.Aggregates.Create(ctx, AggregateParams{Name: "Purchases", Event: "purchase"}); err != nil {
		t.Fatal(err)
	}
	if want := map[string]any{"name": "Purchases", "event": "purchase", "method": "count"}; !reflect.DeepEqual(created, want) {
		t.Errorf("created with %v, want %v", created, want)
	}

	if err := client.Aggregates.Delete(ctx, "a/b"); err != nil {
		t.Fatal(err)
	}
	if want := "DELETE /v1/projects/my-shop/aggregates/a%2Fb"; deleted != want {
		t.Errorf("deleted with %q, want %q", deleted, want)
	}
}

func TestFunnels(t *testing.T) {
	const funnel = `{"id":"f1","name":"Shop conversion","discriminators":["user_id"],"parameters":["shop_id"],
		"steps":[{"results":[{"aggregate":"views","breakout":[""]}],"window_seconds":3600},
		         {"results":[{"aggregate":"purchases","breakout":[""]},{"aggregate":"refunds"}],"window_seconds":604800}],
		"completions":[0,0],
		"instances":[{"id":"f1.abc","template":"f1","arguments":["42"],"completions":[5,2],"created_at":"2026-12-08T01:02:03Z"}],
		"created_at":"2026-12-08T01:02:03Z","created_by":7}`
	var created, instantiated map[string]any
	instanceStatus := 201
	client := newTestClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.Path {
		case "GET /v1/projects/my-shop/funnels":
			writeTestJSON(w, 200, "["+funnel+"]")
		case "POST /v1/projects/my-shop/funnels":
			created = decodeBody(t, r)
			writeTestJSON(w, 201, funnel)
		case "POST /v1/projects/my-shop/funnels/f1/instances":
			instantiated = decodeBody(t, r)
			writeTestJSON(w, instanceStatus, `{"id":"f1.abc","template":"f1","arguments":["42"],"created_at":"2026-12-08T01:02:03Z"}`)
		case "DELETE /v1/projects/my-shop/funnels/f1.abc":
			w.WriteHeader(http.StatusNoContent)
		default:
			writeTestJSON(w, 404, `{"error":"no such thing"}`)
		}
	}))
	ctx := context.Background()

	list, err := client.Funnels.List(ctx)
	if err != nil || len(list) != 1 {
		t.Fatalf("List() = %v, %v", list, err)
	}
	got := list[0]
	wantSteps := []FunnelStep{
		{Results: []AggregateRef{{ID: "views", Breakout: []string{""}}}, Within: time.Hour},
		{Results: []AggregateRef{{ID: "purchases", Breakout: []string{""}}, {ID: "refunds"}}, Within: 7 * 24 * time.Hour},
	}
	if !got.IsTemplate() || !reflect.DeepEqual(got.Steps, wantSteps) || got.CreatedBy != 7 ||
		len(got.Instances) != 1 || !reflect.DeepEqual(got.Instances[0].Completions, []int64{5, 2}) {
		t.Errorf("List()[0] = %+v", got)
	}

	_, err = client.Funnels.Create(ctx, FunnelParams{
		Name:           "Shop conversion",
		Discriminators: []string{"user_id"},
		Parameters:     []string{"shop_id"},
		Steps: []FunnelStep{
			Step(time.Hour, Ref("views", "")),
			Step(7*24*time.Hour, Ref("purchases", ""), Ref("refunds")),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]any{
		"name": "Shop conversion", "discriminators": []any{"user_id"}, "parameters": []any{"shop_id"},
		"steps": []any{
			map[string]any{
				"results":        []any{map[string]any{"aggregate": "views", "breakout": []any{""}}},
				"window_seconds": float64(3600),
			},
			map[string]any{
				"results": []any{
					map[string]any{"aggregate": "purchases", "breakout": []any{""}},
					map[string]any{"aggregate": "refunds"},
				},
				"window_seconds": float64(604800),
			},
		},
	}
	if !reflect.DeepEqual(created, want) {
		t.Errorf("created with %v\nwant %v", created, want)
	}

	for name, step := range map[string]FunnelStep{
		"half a second": Step(1500*time.Millisecond, Ref("a")),
		"too long":      Step(29*24*time.Hour, Ref("a")),
		"no aggregate":  Step(time.Hour),
	} {
		if _, err := client.Funnels.Create(ctx, FunnelParams{Steps: []FunnelStep{step}}); !errors.Is(err, ErrInvalid) {
			t.Errorf("a step of %s: %v, want an invalid error", name, err)
		}
	}

	instance, isNew, err := client.Funnels.Instantiate(ctx, "f1", map[string]any{"shop_id": 42})
	if err != nil || !isNew || instance.ID != "f1.abc" || instance.Template != "f1" {
		t.Errorf("Instantiate() = %+v, %v, %v", instance, isNew, err)
	}
	if want := map[string]any{"values": map[string]any{"shop_id": "42"}}; !reflect.DeepEqual(instantiated, want) {
		t.Errorf("instantiated with %v, want %v", instantiated, want)
	}
	instanceStatus = 200
	if _, isNew, err = client.Funnels.Instantiate(ctx, "f1", map[string]any{"shop_id": 42}); err != nil || isNew {
		t.Errorf("Instantiate() again: created=%v, %v", isNew, err)
	}

	if err := client.Funnels.Delete(ctx, "f1.abc"); err != nil {
		t.Error(err)
	}
	if err := client.Funnels.Delete(ctx, "gone"); !errors.Is(err, ErrNotFound) {
		t.Errorf("deleting what is not there: %v", err)
	}
}

func TestMintToken(t *testing.T) {
	var body map[string]any
	client := newTestClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body = decodeBody(t, r)
		writeTestJSON(w, 201, `{"token":"jwt","expires_at":"2026-12-08T01:17:03Z"}`)
	}))
	token, err := client.MintToken(context.Background(), TokenParams{
		Aggregates: []AggregateRef{Ref("a"), Ref("sold", 42, 7)},
		Funnels:    []string{"f1"},
		ExpiresIn:  10 * time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]any{
		"aggregates": []any{
			map[string]any{"id": "a"},
			map[string]any{"id": "sold", "breakout": []any{"42", "7"}},
		},
		"funnels":    []any{"f1"},
		"expires_in": float64(600),
	}
	if !reflect.DeepEqual(body, want) {
		t.Errorf("minted with %v\nwant %v", body, want)
	}
	if token.Token != "jwt" || !token.ExpiresAt.Equal(time.Date(2026, 12, 8, 1, 17, 3, 0, time.UTC)) {
		t.Errorf("token = %+v", token)
	}
	if _, err := client.MintToken(context.Background(), TokenParams{}); !errors.Is(err, ErrInvalid) {
		t.Errorf("a token for nothing: %v", err)
	}
}

func TestTokenHandler(t *testing.T) {
	var minted map[string]any
	mintStatus := 201
	var reported []error
	client := newTestClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		minted = decodeBody(t, r)
		if mintStatus != 201 {
			writeTestJSON(w, mintStatus, `{"error":"invalid input","fields":{"aggregates":"no such aggregate"}}`)
			return
		}
		writeTestJSON(w, 201, `{"token":"jwt","expires_at":"2026-12-08T01:17:03Z"}`)
	}), WithErrorHandler(func(err error) { reported = append(reported, err) }))

	var requested Query
	var authErr error
	handler := &TokenHandler{
		Client:    client,
		ExpiresIn: 5 * time.Minute,
		Authorize: func(r *http.Request, q Query) (Query, error) {
			requested = q
			// Whatever the page asks for, this user reads shop 42.
			return Query{Aggregates: []AggregateRef{Ref("sold", 42)}}, authErr
		},
	}
	post := func(body string) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/token", strings.NewReader(body)))
		return rec
	}

	rec := post(`{"aggregates":["a","sold:43",{"id":"sold","breakout":["44"]}],"funnels":["f1"]}`)
	if rec.Code != 200 || !strings.Contains(rec.Body.String(), `"token":"jwt"`) || !strings.Contains(rec.Body.String(), `"expires_at"`) {
		t.Errorf("answered %d %s", rec.Code, rec.Body)
	}
	wantRequested := Query{
		Aggregates: []AggregateRef{{ID: "a"}, {ID: "sold", Breakout: []string{"43"}}, {ID: "sold", Breakout: []string{"44"}}},
		Funnels:    []string{"f1"},
	}
	if !reflect.DeepEqual(requested, wantRequested) {
		t.Errorf("Authorize saw %+v\nwant %+v", requested, wantRequested)
	}
	wantMinted := map[string]any{
		"aggregates": []any{map[string]any{"id": "sold", "breakout": []any{"42"}}},
		"expires_in": float64(300),
	}
	if !reflect.DeepEqual(minted, wantMinted) {
		t.Errorf("minted %v\nwant %v", minted, wantMinted)
	}

	if rec := post(`not json`); rec.Code != 400 {
		t.Errorf("a body that is not JSON: %d", rec.Code)
	}
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/token", nil))
	if rec.Code != 405 || rec.Header().Get("Allow") != "POST" {
		t.Errorf("a GET: %d, Allow %q", rec.Code, rec.Header().Get("Allow"))
	}

	minted, authErr = nil, ErrForbidden
	if rec := post(`{"funnels":["f1"]}`); rec.Code != 403 || minted != nil {
		t.Errorf("a refused user: %d, minted %v", rec.Code, minted)
	}
	authErr = errors.New("session store is down")
	if rec := post(`{"funnels":["f1"]}`); rec.Code != 500 || minted != nil || len(reported) != 1 {
		t.Errorf("a failing Authorize: %d, minted %v, reported %v", rec.Code, minted, reported)
	}
	authErr, mintStatus = nil, 422
	if rec := post(`{"funnels":["f1"]}`); rec.Code != 422 || !strings.Contains(rec.Body.String(), "no such aggregate") {
		t.Errorf("a scope the API refuses: %d %s", rec.Code, rec.Body)
	}
	mintStatus = 500
	if rec := post(`{"funnels":["f1"]}`); rec.Code != 502 || len(reported) != 2 {
		t.Errorf("an API that fails: %d, reported %v", rec.Code, reported)
	}
}

// sseServer is a results stream a test writes to by hand. Each connection gets the events queued for it.
type sseServer struct {
	mu          sync.Mutex
	connections int
	queries     []url.Values
	// serve is called for each connection with its number, starting at 1.
	serve func(n int, send func(string), r *http.Request)
}

func (s *sseServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	s.connections++
	n := s.connections
	s.queries = append(s.queries, r.URL.Query())
	s.mu.Unlock()
	w.Header().Set("Content-Type", "text/event-stream")
	w.WriteHeader(http.StatusOK)
	flusher := w.(http.Flusher)
	flusher.Flush()
	s.serve(n, func(text string) {
		io.WriteString(w, text)
		flusher.Flush()
	}, r)
}

func (s *sseServer) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.connections
}

func TestStream(t *testing.T) {
	update := make(chan string)
	server := &sseServer{serve: func(n int, send func(string), r *http.Request) {
		if n == 1 {
			send("retry: 1\n\n" +
				"event: aggregate\ndata: {\"id\":\"a\",\"value\":7}\n\n" +
				"event: aggregate\ndata: {\"id\":\"sold\",\"breakout\":[\"42\",\"big shop\"],\"value\":3}\n\n" +
				"event: funnel\ndata: {\"id\":\"f1\",\"completions\":[120,45,9]}\n\n")
		} else {
			// A new connection sends everything again; what has not changed is not news.
			send("event: aggregate\ndata: {\"id\":\"a\",\"value\":8}\n\n" +
				"event: aggregate\r\ndata: {\"id\":\"sold\",\"breakout\":[\"42\",\"big shop\"],\"value\":3}\r\n\r\n" +
				"event: funnel\ndata: {\"id\":\"f1\",\"completions\":[121,45,9]}\n\n")
		}
		for {
			select {
			case text := <-update:
				if text == "drop" {
					return
				}
				send(text)
			case <-r.Context().Done():
				return
			}
		}
	}}
	var reported atomic.Int32
	client := newTestClient(t, server, WithErrorHandler(func(error) { reported.Add(1) }))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	query := Query{Aggregates: []AggregateRef{Ref("a"), Ref("sold", 42, "big shop")}, Funnels: []string{"f1"}}
	step := 0
	var last error
	for results, err := range client.Stream(ctx, query) {
		if err != nil {
			last = err
			break
		}
		a, _ := results.Value("a")
		sold, soldOK := results.Value("sold", 42, "big shop")
		funnel, _ := results.Funnel("f1")
		step++
		switch step {
		case 1:
			if a != 7 || sold != 3 || !reflect.DeepEqual(funnel, []int64{120, 45, 9}) {
				t.Errorf("first results: a=%v sold=%v funnel=%v", a, sold, funnel)
			}
			update <- ": keepalive\n\nevent: unknown\ndata: {}\n\nevent: funnel\ndata: {\"id\":\"f1\",\"completions\":[121,45,9]}\n\n"
		case 2:
			if a != 7 || !soldOK || funnel[0] != 121 {
				t.Errorf("after an update: a=%v sold=%v funnel=%v", a, sold, funnel)
			}
			update <- "drop"
		case 3:
			if a != 8 || sold != 3 || funnel[0] != 121 {
				t.Errorf("after reconnecting: a=%v sold=%v funnel=%v", a, sold, funnel)
			}
			cancel()
		default:
			t.Errorf("an unexpected result %d", step)
		}
	}
	if step != 3 || !errors.Is(last, context.Canceled) {
		t.Errorf("ended after %d results with %v, want 3 and context.Canceled", step, last)
	}
	if server.count() != 2 || reported.Load() != 1 {
		t.Errorf("%d connections and %d reported errors, want 2 and 1", server.count(), reported.Load())
	}
	if ids := server.queries[0].Get("ids"); ids != "a,sold:42:big+shop" || server.queries[0].Get("funnels") != "f1" {
		t.Errorf("streamed %v", server.queries[0])
	}
}

func TestStreamStopsWhenTheLoopBreaks(t *testing.T) {
	closed := make(chan struct{})
	server := &sseServer{serve: func(n int, send func(string), r *http.Request) {
		send("event: aggregate\ndata: {\"id\":\"a\",\"value\":1}\n\n")
		<-r.Context().Done()
		close(closed)
	}}
	client := newTestClient(t, server)
	for v, err := range client.Aggregate("a").Stream(context.Background()) {
		if err != nil || v != 1 {
			t.Errorf("got %v, %v", v, err)
		}
		break
	}
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Error("the connection stayed open after the loop ended")
	}
}

func TestStreamEndsOnAnErrorThatWillNotPass(t *testing.T) {
	var requests atomic.Int32
	client := newTestClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		writeTestJSON(w, 422, `{"error":"invalid input","fields":{"funnels":"This project has no funnel \"nope\"."}}`)
	}))
	var got []error
	for _, err := range client.Funnel("nope").Stream(context.Background()) {
		got = append(got, err)
	}
	var e *Error
	if len(got) != 1 || !errors.As(got[0], &e) || e.Fields["funnels"] == "" || requests.Load() != 1 {
		t.Errorf("ended with %v after %d requests", got, requests.Load())
	}
}

func TestStreamRetriesWhileTheServerFails(t *testing.T) {
	var requests atomic.Int32
	server := &sseServer{serve: func(n int, send func(string), r *http.Request) {
		send("event: funnel\ndata: {\"id\":\"f1\",\"completions\":[1,0]}\n\n")
		<-r.Context().Done()
	}}
	client := newTestClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if requests.Add(1) < 3 {
			writeTestJSON(w, 503, `{"error":"starting"}`)
			return
		}
		server.ServeHTTP(w, r)
	}))
	for completions, err := range client.Funnel("f1").Stream(context.Background()) {
		if err != nil || !reflect.DeepEqual(completions, []int64{1, 0}) {
			t.Errorf("got %v, %v", completions, err)
		}
		break
	}
	if requests.Load() != 3 {
		t.Errorf("%d requests, want 3", requests.Load())
	}
}

func TestStreamReconnectsWhenTheConnectionGoesSilent(t *testing.T) {
	server := &sseServer{serve: func(n int, send func(string), r *http.Request) {
		send(fmt.Sprintf("event: aggregate\ndata: {\"id\":\"a\",\"value\":%d}\n\n", n))
		<-r.Context().Done()
	}}
	client := newTestClient(t, server)
	client.streamIdle = 30 * time.Millisecond
	var seen []float64
	for v, err := range client.Aggregate("a").Stream(context.Background()) {
		if err != nil {
			t.Fatal(err)
		}
		if seen = append(seen, v); len(seen) == 2 {
			break
		}
	}
	if !reflect.DeepEqual(seen, []float64{1, 2}) {
		t.Errorf("saw %v, want [1 2]", seen)
	}
}

func TestStreamSplitsLargeQueries(t *testing.T) {
	server := &sseServer{serve: func(n int, send func(string), r *http.Request) {
		var out strings.Builder
		for _, spec := range strings.Split(r.URL.Query().Get("ids"), ",") {
			ref, _ := ParseRef(spec)
			fmt.Fprintf(&out, "event: aggregate\ndata: {\"id\":%q,\"breakout\":[%q],\"value\":1}\n\n", ref.ID, ref.Breakout[0])
		}
		send(out.String())
		<-r.Context().Done()
	}}
	client := newTestClient(t, server)
	var q Query
	for i := range 130 {
		q.Aggregates = append(q.Aggregates, Ref("sold", i))
	}
	for results, err := range client.Stream(context.Background(), q) {
		if err != nil {
			t.Fatal(err)
		}
		count := 0
		for range results.Aggregates() {
			count++
		}
		if count == 130 {
			break
		}
	}
	if server.count() != 2 {
		t.Errorf("%d connections, want 2", server.count())
	}
}

func TestBreakouts(t *testing.T) {
	const cursor = "9007199254740993"
	c := newTestClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" || r.URL.Path != "/v1/projects/my-shop/aggregates/sold/breakouts" || r.Header.Get("Authorization") != "Bearer fsk_test" {
			t.Errorf("unexpected request %v", r)
		}
		if r.URL.RawQuery == "" {
			fmt.Fprint(w, `{"rows":[],"cursor":"9007199254740993"}`)
			return
		}
		if r.URL.Query().Get("cursor") != cursor {
			t.Errorf("unexpected cursor %v", r.URL)
		}
		fmt.Fprint(w, `{"rows":[{"breakout":["42","a:b,c"],"value":12.5}],"cursor":"0"}`)
	}))
	page, err := c.Aggregates.Breakouts(context.Background(), "sold", "")
	if err != nil || page.Cursor != cursor || len(page.Rows) != 0 {
		t.Fatalf("first page %v %v", page, err)
	}
	page, err = c.Aggregates.Breakouts(context.Background(), "sold", page.Cursor)
	if err != nil || page.Cursor != "0" || len(page.Rows) != 1 || page.Rows[0].Value != 12.5 || strings.Join(page.Rows[0].Breakout, "/") != "42/a:b,c" {
		t.Fatalf("last page %v %v", page, err)
	}
}

func TestSeries(t *testing.T) {
	c := newTestClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if r.URL.Path != "/v1/projects/my-shop/results/series" || q.Get("ids") != Ref("a", "x:y").String() || q.Get("from") != "1000" || q.Get("to") != "6000" || q.Get("interval") != "5s" {
			t.Errorf("url %s", r.URL)
		}
		fmt.Fprint(w, `{"interval":"5s","points":[{"start":0,"value":7}]}`)
	}))
	v, err := c.Series(context.Background(), Ref("a", "x:y"), time.Unix(1, 0), time.Unix(6, 0), "5s")
	if err != nil || len(v.Points) != 1 || v.Points[0].Value != 7 {
		t.Fatalf("%v %v", v, err)
	}
}

func TestStreamBreakouts(t *testing.T) {
	c := newTestClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.RequestURI() != "/v1/projects/my-shop/results/stream?breakouts=sold" {
			t.Error(r.URL)
		}
		w.Header().Set("Content-Type", "text/event-stream")
		for _, shop := range []string{"42", "43"} {
			fmt.Fprintf(w, "event: breakout\ndata: {\"id\":\"sold\",\"breakout\":[%q,\"7\"],\"value\":2.5}\n\n", shop)
		}
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	}))
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	var shops []string
	for row, err := range c.StreamBreakouts(ctx, "sold") {
		if err != nil || row.Value != 2.5 || len(row.Breakout) != 2 {
			t.Fatalf("%v %v", row, err)
		}
		shops = append(shops, row.Breakout[0])
		if len(shops) == 2 {
			break
		}
	}
	if strings.Join(shops, ",") != "42,43" {
		t.Fatal(shops)
	}
}

func TestBreakoutTokenHandler(t *testing.T) {
	c := newTestClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body mintJSON
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || strings.Join(body.Breakouts, ",") != "sold" {
			t.Errorf("body %v %v", body, err)
		}
		fmt.Fprint(w, `{"token":"abc","expires_at":"2030-01-01T00:00:00Z"}`)
	}))
	h := TokenHandler{Client: c, Authorize: func(r *http.Request, q Query) (Query, error) { return q, nil }}
	for _, want := range []int{403, 200} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("POST", "/", strings.NewReader(`{"breakouts":["sold"]}`)))
		if w.Code != want {
			t.Fatal(w.Code, w.Body)
		}
		h.AllowBreakouts = true
	}
}
