package foldstream

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
)

const userAgent = "foldstream-go"

// withTimeout gives ctx the client's timeout unless it already has a deadline.
func (c *Client) withTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	if _, ok := ctx.Deadline(); ok || c.timeout <= 0 {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, c.timeout)
}

// projectURL is the API's URL for a path under the client's project.
func (c *Client) projectURL(path string, query url.Values) string {
	u := c.apiURL + "/v1/projects/" + c.project + path
	if len(query) > 0 {
		u += "?" + query.Encode()
	}
	return u
}

// apiRequest builds an authorized request to the API. body, if not nil, is sent as JSON.
func (c *Client) apiRequest(ctx context.Context, method, url string, body any) (*http.Request, error) {
	if c.key == "" {
		return nil, configError("no backend key: pass WithKey or set FOLDSTREAM_KEY")
	}
	var reader io.Reader
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			return nil, &Error{Code: CodeInvalid, Message: "the request cannot be encoded", Err: err}
		}
		reader = bytes.NewReader(encoded)
	}
	req, err := http.NewRequestWithContext(ctx, method, url, reader)
	if err != nil {
		return nil, &Error{Code: CodeConfig, Message: "the request cannot be built", Err: err}
	}
	req.Header.Set("Authorization", "Bearer "+c.key)
	req.Header.Set("User-Agent", userAgent)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	return req, nil
}

// call sends one request to the API and decodes its JSON answer into out, unless out is nil. It returns the
// answer's status.
func (c *Client) call(ctx context.Context, method, url string, body, out any) (int, error) {
	ctx, cancel := c.withTimeout(ctx)
	defer cancel()
	req, err := c.apiRequest(ctx, method, url, body)
	if err != nil {
		return 0, err
	}
	req.Header.Set("Accept", "application/json")
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return 0, networkError(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return resp.StatusCode, responseError(resp)
	}
	if out == nil {
		_, _ = io.Copy(io.Discard, resp.Body)
		return resp.StatusCode, nil
	}
	if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
		if ctx.Err() != nil {
			return resp.StatusCode, networkError(err)
		}
		return resp.StatusCode, &Error{
			Code: CodeServer, Status: resp.StatusCode, Message: "the answer could not be read", Err: err,
		}
	}
	return resp.StatusCode, nil
}

// responseError turns an answer that is not a success into an Error, reading the message the API gives.
func responseError(resp *http.Response) *Error {
	e := &Error{Code: codeForStatus(resp.StatusCode), Status: resp.StatusCode}
	var body struct {
		Error  string            `json:"error"`
		Fields map[string]string `json:"fields"`
	}
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if json.Unmarshal(raw, &body) == nil {
		e.Message, e.Fields = body.Error, body.Fields
	}
	if e.Message == "" {
		e.Message = http.StatusText(resp.StatusCode)
	}
	return e
}
