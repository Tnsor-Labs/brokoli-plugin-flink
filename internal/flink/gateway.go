package flink

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/Tnsor-Labs/brokoli-plugin-flink/internal/rest"
)

// gateway is a SQL Gateway. Version 2 of its API is in every Flink since 1.17.
type gateway struct{ api *rest.Client }

func (g gateway) do(ctx context.Context, method string, path []string, query url.Values, body, out any) error {
	err := g.api.Do(ctx, method, append([]string{"v2"}, path...), query, body, out)
	if e, ok := errors.AsType[*rest.Error](err); ok && !rest.Unreachable(err) {
		return &sqlError{reason(e), e.Body}
	}
	return err
}

// sqlError is what the gateway says about a statement or a session.
type sqlError struct{ reason, body string }

func (e *sqlError) Error() string { return e.reason }

func (e *sqlError) noSession() bool {
	return strings.Contains(e.body, "Session '") && strings.Contains(e.body, "does not exist")
}

func (g gateway) open(ctx context.Context, properties map[string]string) (string, error) {
	var answer struct {
		Handle string `json:"sessionHandle"`
	}
	err := g.do(ctx, http.MethodPost, []string{"sessions"}, nil, map[string]any{"properties": properties}, &answer)
	return answer.Handle, err
}

// alive keeps a session from being closed as idle.
func (g gateway) alive(ctx context.Context, session string) error {
	return g.do(ctx, http.MethodPost, []string{"sessions", session, "heartbeat"}, nil, struct{}{}, nil)
}

func (g gateway) close(ctx context.Context, session string) error {
	return g.do(ctx, http.MethodDelete, []string{"sessions", session}, nil, nil, nil)
}

// execute hands over a statement, and gives what its result is asked with.
func (g gateway) execute(ctx context.Context, session, statement string, config map[string]string) (string, error) {
	var answer struct {
		Handle string `json:"operationHandle"`
	}
	err := g.do(ctx, http.MethodPost, []string{"sessions", session, "statements"}, nil,
		map[string]any{"statement": statement, "executionConfig": config}, &answer)
	return answer.Handle, err
}

func (g gateway) cancel(ctx context.Context, session, operation string) error {
	return g.do(ctx, http.MethodPost, []string{"sessions", session, "operations", operation, "cancel"}, nil, struct{}{}, nil)
}

// page is a part of the result of a statement.
type page struct {
	Type    string `json:"resultType"` // NOT_READY, PAYLOAD or EOS
	Kind    string `json:"resultKind"` // SUCCESS is a bare OK
	IsQuery bool   `json:"isQueryResult"`
	JobID   string `json:"jobID"`
	Next    string `json:"nextResultUri"`
	Results struct {
		Columns []struct {
			Name string `json:"name"`
			Type struct {
				Name string `json:"type"`
			} `json:"logicalType"`
		} `json:"columns"`
		Data []struct {
			Kind   string `json:"kind"`
			Fields []any  `json:"fields"`
		} `json:"data"`
	} `json:"results"`
}

func (p *page) ready() bool { return p.Type != "NOT_READY" }
func (p *page) last() bool  { return p.Type == "EOS" || p.Next == "" }

// fetch reads a page of a result. The same one can be asked for again until
// the one after it has been.
func (g gateway) fetch(ctx context.Context, session, operation string, token int64) (*page, error) {
	var p page
	err := g.do(ctx, http.MethodGet, []string{"sessions", session, "operations", operation, "result", strconv.FormatInt(token, 10)},
		url.Values{"rowFormat": {"JSON"}}, nil, &p)
	return &p, err
}

// after is the token of the page behind p.
func (p *page) after() (int64, error) {
	u, err := url.Parse(p.Next)
	if err != nil {
		return 0, err
	}
	token, err := strconv.ParseInt(u.Path[strings.LastIndexByte(u.Path, '/')+1:], 10, 64)
	if err != nil {
		return 0, fmt.Errorf("the SQL Gateway names an unknown next page %q", p.Next)
	}
	return token, nil
}
