package foldstream

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"time"
)

// TokenParams says what a browser token may read and for how long.
type TokenParams struct {
	// Breakouts grants stream access to every current and future combination of these aggregates.
	Breakouts []string
	// Aggregates are the aggregate results the token reads. For an aggregate with a breakout, a reference names
	// one combination: a token for shop 42 cannot read shop 43.
	Aggregates []AggregateRef
	// Funnels are the IDs of the funnels, or instances of funnel templates, the token reads.
	Funnels []string
	// ExpiresIn is the token's lifetime: 15 minutes when zero, an hour at most.
	ExpiresIn time.Duration
}

// Token is a browser token as the API answers. It marshals to the JSON the JavaScript SDK expects from a token
// endpoint, so it can be written to a response as it is.
type Token struct {
	Token string `json:"token"`
	// ExpiresAt is when to ask for a fresh token.
	ExpiresAt time.Time `json:"expires_at"`
}

type grantJSON struct {
	ID       string   `json:"id"`
	Breakout []string `json:"breakout,omitempty"`
}

type mintJSON struct {
	Breakouts  []string    `json:"breakouts,omitempty"`
	Aggregates []grantJSON `json:"aggregates,omitempty"`
	Funnels    []string    `json:"funnels,omitempty"`
	ExpiresIn  int64       `json:"expires_in,omitempty"`
}

// MintToken makes a token for one of your own users' browsers. It reads exactly the aggregates and funnels named,
// at most a hundred together, until it expires. Nothing is stored for a token: it stays usable until it expires
// even if the key that minted it is revoked, so keep lifetimes short.
//
// A backend key reads everything in its project. Which results a given user may see is for your application to
// decide before it calls this.
func (c *Client) MintToken(ctx context.Context, params TokenParams) (*Token, error) {
	if len(params.Aggregates)+len(params.Funnels)+len(params.Breakouts) == 0 {
		return nil, invalidError("name at least one aggregate or funnel for the token to read")
	}
	if params.ExpiresIn < 0 || params.ExpiresIn%time.Second != 0 {
		return nil, invalidError("ExpiresIn is %v; it must be whole seconds", params.ExpiresIn)
	}
	body := mintJSON{Breakouts: params.Breakouts, Funnels: params.Funnels, ExpiresIn: int64(params.ExpiresIn / time.Second)}
	for _, ref := range params.Aggregates {
		body.Aggregates = append(body.Aggregates, grantJSON{ID: ref.ID, Breakout: ref.Breakout})
	}
	var out Token
	if _, err := c.call(ctx, http.MethodPost, c.projectURL("/tokens", nil), body, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// TokenHandler is the endpoint a page built with the JavaScript SDK points its tokenUrl at. The page posts the
// results it wants to read; the handler asks Authorize and answers with a token for what it allows.
//
//	mux.Handle("POST /api/foldstream-token", &foldstream.TokenHandler{
//		Client: client,
//		Authorize: func(r *http.Request, requested foldstream.Query) (foldstream.Query, error) {
//			shop, ok := shopOf(r) // your session
//			if !ok {
//				return foldstream.Query{}, foldstream.ErrForbidden
//			}
//			return foldstream.Query{Aggregates: []foldstream.AggregateRef{foldstream.Ref("revenue", shop.ID)}}, nil
//		},
//	})
type TokenHandler struct {
	// AllowBreakouts enables aggregate-wide requests. Authorize must check every requested Breakouts ID.
	AllowBreakouts bool
	// Client mints the tokens.
	Client *Client
	// Authorize decides what this request's user may read. requested is what their page asked for; the query
	// returned is what the token is minted for, so return requested to allow exactly that. Return ErrForbidden to
	// refuse; any other error answers 500.
	//
	// This is the only thing between a visitor and the project's numbers. Check who is asking, and check every
	// aggregate ID, every breakout value (a shop ID, an account ID) and every funnel ID asked for: being signed
	// in does not by itself make a result that user's to see.
	Authorize func(r *http.Request, requested Query) (Query, error)
	// ExpiresIn is each token's lifetime: 15 minutes when zero, an hour at most.
	ExpiresIn time.Duration
}

func (h *TokenHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if h.Client == nil || h.Authorize == nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "The token endpoint is not set up."})
		return
	}
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeJSON(w, http.StatusMethodNotAllowed, map[string]any{"error": "Ask for a token with POST."})
		return
	}
	requested, err := readScope(http.MaxBytesReader(w, r.Body, 1<<20))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{
			"error": `Send what to read as JSON: { "aggregates": […], "funnels": […] }.`,
		})
		return
	}
	if len(requested.Breakouts) > 0 && !h.AllowBreakouts {
		writeJSON(w, http.StatusForbidden, map[string]any{"error": "Aggregate-wide subscriptions are disabled."})
		return
	}
	allowed, err := h.Authorize(r, requested)
	if errors.Is(err, ErrForbidden) {
		writeJSON(w, http.StatusForbidden, map[string]any{"error": "You may not read this."})
		return
	}
	if err != nil {
		h.Client.report(err)
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "A token could not be minted."})
		return
	}
	token, err := h.Client.MintToken(r.Context(), TokenParams{
		Breakouts: allowed.Breakouts, Aggregates: allowed.Aggregates, Funnels: allowed.Funnels, ExpiresIn: h.ExpiresIn,
	})
	if err != nil {
		var e *Error
		if errors.As(err, &e) && e.Code == CodeInvalid {
			writeJSON(w, http.StatusUnprocessableEntity, map[string]any{"error": "invalid input", "fields": e.Fields})
			return
		}
		h.Client.report(err)
		writeJSON(w, http.StatusBadGateway, map[string]any{"error": "A token could not be minted."})
		return
	}
	writeJSON(w, http.StatusOK, token)
}

// readScope reads what a page asks to read: aggregates as IDs, references as the HTTP API names them, or
// {"id", "breakout"} objects, and funnels as IDs.
func readScope(body io.Reader) (Query, error) {
	var in struct {
		Breakouts  []string          `json:"breakouts"`
		Aggregates []json.RawMessage `json:"aggregates"`
		Funnels    []string          `json:"funnels"`
	}
	if err := json.NewDecoder(body).Decode(&in); err != nil {
		return Query{}, err
	}
	q := Query{Breakouts: in.Breakouts, Funnels: in.Funnels}
	for _, raw := range in.Aggregates {
		raw = bytes.TrimSpace(raw)
		if len(raw) > 0 && raw[0] == '"' {
			var spec string
			if err := json.Unmarshal(raw, &spec); err != nil {
				return Query{}, err
			}
			ref, err := ParseRef(spec)
			if err != nil {
				return Query{}, err
			}
			q.Aggregates = append(q.Aggregates, ref)
			continue
		}
		var grant grantJSON
		if err := json.Unmarshal(raw, &grant); err != nil {
			return Query{}, err
		}
		if grant.ID == "" {
			return Query{}, errors.New("an aggregate without an id")
		}
		q.Aggregates = append(q.Aggregates, AggregateRef{ID: grant.ID, Breakout: grant.Breakout})
	}
	return q, nil
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}
