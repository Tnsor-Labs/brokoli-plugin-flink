package flink

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/Tnsor-Labs/brokoli-plugin-go/action"
	"github.com/Tnsor-Labs/brokoli-plugin-go/config"
	"github.com/Tnsor-Labs/brokoli-plugin-go/rest"
)

// SQLType is the node type that runs a script on the SQL Gateway.
const SQLType = "flink_sql"

type sqlConfig struct {
	common
	SQL  string `json:"sql"`
	Mode string `json:"mode"`
}

func (c *sqlConfig) problem() error {
	if len(split(c.SQL)) == 0 {
		return errors.New("sql has no statement")
	}
	if !config.OneOf(c.Mode, "", "batch", "streaming") {
		return fmt.Errorf("mode is batch or streaming, not %q", c.Mode)
	}
	return c.common.problem()
}

// sqlState is what the next look at a script needs.
type sqlState struct {
	Session   string `json:"session,omitempty"`
	Statement int    `json:"statement"`           // the one that runs or comes next, from 0
	Operation string `json:"operation,omitempty"` // it was handed over
	Job       string `json:"job,omitempty"`       // it started this one
	Done      []job  `json:"done,omitempty"`      // the jobs of the statements before
}

// sqlStep runs the statements of a script one after another. Each waits for
// the job of the one before, so it can read what that one wrote.
type sqlStep struct {
	sqlConfig
	run        action.Run
	cluster    cluster
	gateway    gateway
	statements []string
	state      sqlState
	heard      time.Time // when the gateway last heard that the session is in use
}

// openSQL is the step of a flink_sql node.
func openSQL(req *action.Request, state json.RawMessage) (action.Step, error) {
	s := &sqlStep{run: req.Run}
	if err := config.Decode(req.Config, &s.sqlConfig); err != nil {
		return nil, err
	}
	if err := s.problem(); err != nil {
		return nil, err
	}
	connection, err := req.Connection(s.ConnID)
	if err != nil {
		return nil, err
	}
	if s.cluster, s.gateway.api, err = clients(connection); err != nil {
		return nil, err
	}
	s.statements = split(s.SQL)
	return s, config.Restore(state, &s.state)
}

func (s *sqlStep) State() any { return s.state }

// name is what a job of this attempt is called: it tells its jobs from those
// of every other one, also when nothing else is left of the attempt.
func (s *sqlStep) name(statement int) string {
	return fmt.Sprintf("%s %d/%d %s", s.title(s.run), statement+1, len(s.statements), s.mark())
}

func (s *sqlStep) mark() string { return "[" + s.run.Key + "]" }

func (s *sqlStep) Look(ctx context.Context, out *action.Output) (bool, string, error) {
	resumed := s.state.Session != ""
	done, message, err := s.look(ctx, out)
	if resumed && rest.Unreachable(err) {
		// It may be a restart, and the job goes on meanwhile.
		return false, "Flink does not answer: " + err.Error(), nil
	}
	if e, ok := errors.AsType[*sqlError](err); ok && resumed && e.noSession() {
		err = errors.New("the SQL Gateway has closed the session of the script: it was restarted, " +
			"or did not hear of it for longer than its sql-gateway.session.idle-timeout")
	}
	if err != nil && len(s.statements) > 1 {
		err = fmt.Errorf("statement %d of %d: %w", s.state.Statement+1, len(s.statements), err)
	}
	return done, message, err
}

func (s *sqlStep) look(ctx context.Context, out *action.Output) (bool, string, error) {
	if s.state.Session == "" {
		if err := s.begin(ctx); err != nil {
			return false, "", err
		}
		s.heard = time.Now()
	} else if s.unfinished() && time.Since(s.heard) > time.Minute {
		if err := s.gateway.alive(ctx, s.state.Session); err != nil {
			return false, "", err
		}
		s.heard = time.Now()
	}
	for s.state.Statement < len(s.statements) {
		if message, err := s.advance(ctx, out); message != "" || err != nil {
			return false, message, err
		}
	}
	_ = s.gateway.close(ctx, s.state.Session) // it would time out by itself
	return true, "", report(out, s.state.Done...)
}

// unfinished reports whether the script still needs its session.
func (s *sqlStep) unfinished() bool {
	return s.state.Job == "" || s.state.Statement < len(s.statements)-1
}

const runtimeMode = "execution.runtime-mode"

func (c *sqlConfig) mode() string {
	return cmp.Or(c.Mode, strings.ToLower(string(c.Conf[runtimeMode])), "batch")
}

func (s *sqlStep) begin(ctx context.Context) (err error) {
	settings := s.settings()
	settings[runtimeMode] = s.mode()
	s.state.Session, err = s.gateway.open(ctx, settings)
	if rest.Unreachable(err) {
		return fmt.Errorf("the SQL Gateway, whose address is sql_gateway in the extra of the connection, does not answer: %w", err)
	}
	return err
}

// advance does the next thing for the current statement. A message says what
// it waits for; without one there is more to do at once.
func (s *sqlStep) advance(ctx context.Context, out *action.Output) (waitsFor string, err error) {
	switch st := &s.state; {
	case st.Job != "":
		return s.waitForJob(ctx, out)
	case st.Operation != "":
		return s.waitForResult(ctx, out)
	default:
		// The same attempt may have been here before, on a machine that is gone.
		name := s.name(st.Statement)
		before, err := s.cluster.jobsNamed(ctx, name)
		if err != nil {
			return "", err
		}
		if len(before) > 0 {
			st.Job = before[0].ID
			out.Log("info", "going on with job "+st.Job+", which this step had started")
			return "", nil
		}
		st.Operation, err = s.gateway.execute(ctx, st.Session, s.statements[st.Statement], map[string]string{"pipeline.name": name})
		if rest.Unreachable(err) {
			// It may run or not. To hand it over again could write its rows twice.
			err = fmt.Errorf("the SQL Gateway went away while it got the statement: %s", err)
		}
		return "", err
	}
}

func (s *sqlStep) next() {
	s.state = sqlState{Session: s.state.Session, Statement: s.state.Statement + 1, Done: s.state.Done}
}

func (s *sqlStep) isLast() bool { return s.state.Statement == len(s.statements)-1 }

func (s *sqlStep) waitForJob(ctx context.Context, out *action.Output) (string, error) {
	state, done, err := s.cluster.watch(ctx, out, s.state.Job, s.untilRunning(s.mode() == "streaming"))
	if err != nil {
		return "", err
	}
	if !done {
		return fmt.Sprintf("job %s of statement %d/%d is %s", s.state.Job, s.state.Statement+1, len(s.statements), state), nil
	}
	s.state.Done = append(s.state.Done, job{s.state.Job, s.name(s.state.Statement), state})
	s.next()
	return "", nil
}

func (s *sqlStep) waitForResult(ctx context.Context, out *action.Output) (string, error) {
	p, err := s.gateway.fetch(ctx, s.state.Session, s.state.Operation, 0)
	if err != nil {
		return "", err
	}
	if !p.ready() {
		return fmt.Sprintf("statement %d/%d is running", s.state.Statement+1, len(s.statements)), nil
	}
	if p.JobID != "" && !p.IsQuery {
		s.state.Job = p.JobID
		s.cluster.started(out, p.JobID, fmt.Sprintf("statement %d/%d", s.state.Statement+1, len(s.statements)))
		return "", nil
	}
	// The rows of a statement in the middle have nowhere to go.
	if s.isLast() && p.Kind != "SUCCESS" {
		if err := s.rows(ctx, out, p); err != nil {
			return "", err
		}
		s.state.Done = nil // the rows are the output
	}
	s.next()
	return "", nil
}

// rows writes the result that starts with p.
func (s *sqlStep) rows(ctx context.Context, out *action.Output, p *page) error {
	for {
		for _, row := range p.Results.Data {
			if row.Kind != "INSERT" {
				return errors.New("the query changes rows that it has already returned: use the mode batch, or write the result to a table")
			}
			fields := make([]action.Field, len(row.Fields))
			for i, value := range row.Fields {
				column := p.Results.Columns[i]
				fields[i] = action.Field{Name: column.Name, Value: cell(column.Type.Name, value)}
			}
			if err := out.Record(fields...); err != nil {
				return err
			}
		}
		if p.last() {
			return nil
		}
		token, err := p.after()
		if err != nil {
			return err
		}
		if p, err = s.page(ctx, token); err != nil {
			return err
		}
	}
}

// page is the page at token once it is there. Rows have been written already,
// so the step cannot start again when the gateway is away for a moment.
func (s *sqlStep) page(ctx context.Context, token int64) (*page, error) {
	for tries := 0; ; {
		p, err := s.gateway.fetch(ctx, s.state.Session, s.state.Operation, token)
		if err == nil && p.ready() {
			return p, nil
		}
		if err != nil {
			if tries++; !rest.Unreachable(err) || tries > 5 {
				return nil, err
			}
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(200 * time.Millisecond << tries):
		}
	}
}

// cell is a value as Brokoli has it. Only bytes differ: Flink has their base64.
func cell(kind string, value any) any {
	if text, ok := value.(string); ok && strings.HasSuffix(kind, "BINARY") {
		return map[string]string{"$brokoli:bytes": text}
	}
	return value
}

func (s *sqlStep) Stop(ctx context.Context) error {
	if s.state.Session != "" {
		if s.state.Operation != "" && s.state.Job == "" {
			_ = s.gateway.cancel(ctx, s.state.Session, s.state.Operation)
		}
		_ = s.gateway.close(ctx, s.state.Session)
	}
	// By name, and not from the state: a statement may have started a job
	// whose id nobody has seen.
	jobs, err := s.cluster.jobsNamed(ctx, s.mark())
	if s.state.Session == "" && len(jobs) == 0 {
		return nil // nothing was started, and the step says itself what is wrong
	}
	for _, j := range jobs {
		if !j.ended() {
			err = errors.Join(err, s.cluster.cancel(ctx, j.ID))
		}
	}
	return err
}
