// Package rest is a client for a JSON API.
package rest

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// Client calls the API at one address.
type Client struct {
	base            *url.URL
	login, password string
	headers         map[string]string
	http            *http.Client
}

const (
	callTimeout = 60 * time.Second
	maxAnswer   = 256 << 20
)

// New is a client for the API at address, which has a scheme.
func New(address, login, password string, headers map[string]string) (*Client, error) {
	u, err := url.Parse(address)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, fmt.Errorf("%q is not the address of an API: it starts with http:// or https:// and a host", address)
	}
	return &Client{base: u, login: login, password: password, headers: headers, http: &http.Client{Timeout: callTimeout}}, nil
}

// URL is an address below the base.
func (c *Client) URL(path ...string) string { return c.base.JoinPath(path...).String() }

// Host is where the client calls, for a message.
func (c *Client) Host() string { return c.base.Host }

// Error is an answer that says no.
type Error struct {
	Status int
	Body   string
}

func (e *Error) Error() string {
	return fmt.Sprintf("HTTP %d: %s", e.Status, cmp.Or(strings.TrimSpace(e.Body), http.StatusText(e.Status)))
}

// IsStatus reports whether err is an answer with one of these codes.
func IsStatus(err error, codes ...int) bool {
	e, ok := errors.AsType[*Error](err)
	for _, code := range codes {
		if ok && e.Status == code {
			return true
		}
	}
	return false
}

// Unreachable reports whether err says nothing about what was asked for: the
// API did not answer, or something in front of it did.
func Unreachable(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) {
		return false
	}
	if _, ok := errors.AsType[*url.Error](err); ok {
		return true
	}
	return IsStatus(err, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout, http.StatusTooManyRequests)
}

// Do sends body, if there is one, and reads the answer into out, if there is
// one. path is joined to the base; query may be nil.
func (c *Client) Do(ctx context.Context, method string, path []string, query url.Values, body, out any) error {
	var payload io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return err
		}
		payload = bytes.NewReader(b)
	}
	u := c.base.JoinPath(path...)
	u.RawQuery = query.Encode()
	req, err := http.NewRequestWithContext(ctx, method, u.String(), payload)
	if err != nil {
		return err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for name, value := range c.headers {
		req.Header.Set(name, value)
	}
	if c.login != "" || c.password != "" {
		req.SetBasicAuth(c.login, c.password)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		if strings.Contains(err.Error(), "server gave HTTP response to HTTPS client") {
			return fmt.Errorf("%s answers without TLS: write http:// in front of the host of the connection", c.Host())
		}
		return err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(io.LimitReader(resp.Body, maxAnswer+1))
	if err != nil {
		return &url.Error{Op: method, URL: u.Redacted(), Err: err}
	}
	if len(b) > maxAnswer {
		return fmt.Errorf("%s answers with more than %d MiB", c.Host(), maxAnswer>>20)
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return &Error{resp.StatusCode, string(b)}
	}
	if out == nil {
		return nil
	}
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.UseNumber() // a BIGINT does not fit a float64
	if err := dec.Decode(out); err != nil {
		return fmt.Errorf("%s does not answer with JSON as expected: %w", c.Host(), err)
	}
	return nil
}
