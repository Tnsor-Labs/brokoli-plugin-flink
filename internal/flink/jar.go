package flink

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strings"

	"github.com/Tnsor-Labs/brokoli-plugin-go/action"
	"github.com/Tnsor-Labs/brokoli-plugin-go/config"
	"github.com/Tnsor-Labs/brokoli-plugin-go/rest"
)

// JarType is the node type that runs a jar which the cluster has.
const JarType = "flink_jar"

type jarConfig struct {
	common
	Jar           string        `json:"jar"`
	EntryClass    string        `json:"entry_class"`
	Args          []config.Text `json:"args"`
	Parallelism   config.Number `json:"parallelism"`
	FromSavepoint string        `json:"from_savepoint"`
	SkipState     config.Flag   `json:"allow_non_restored_state"`
}

func (c *jarConfig) problem() error {
	if c.Jar == "" {
		return errors.New("jar is missing: the name of a jar that was uploaded to the cluster")
	}
	if c.Parallelism < 0 {
		return errors.New("parallelism is not less than 0")
	}
	if c.SkipState && c.FromSavepoint == "" {
		return errors.New("allow_non_restored_state is for from_savepoint, which is not set")
	}
	return c.common.problem()
}

type jarState struct {
	Seen bool `json:"seen"` // the cluster has the job
}

type jarStep struct {
	jarConfig
	run     action.Run
	cluster cluster
	job     string
	state   jarState
}

// openJar is the step of a flink_jar node.
func openJar(req *action.Request, state json.RawMessage) (action.Step, error) {
	s := &jarStep{run: req.Run, job: jobID(req.Run.Key)}
	if err := config.Decode(req.Config, &s.jarConfig); err != nil {
		return nil, err
	}
	if err := s.problem(); err != nil {
		return nil, err
	}
	connection, err := req.Connection(s.ConnID)
	if err != nil {
		return nil, err
	}
	if s.cluster, _, err = clients(connection); err != nil {
		return nil, err
	}
	return s, config.Restore(state, &s.state)
}

// jobID is the id that the job of an attempt gets, so that it is started once
// however often the attempt is made again.
func jobID(key string) string {
	sum := sha256.Sum256([]byte(key))
	return hex.EncodeToString(sum[:16])
}

func (s *jarStep) State() any { return s.state }

func (s *jarStep) Look(ctx context.Context, out *action.Output) (bool, string, error) {
	resumed := s.state.Seen
	if !s.state.Seen {
		if err := s.start(ctx, out); err != nil {
			return false, "", err
		}
	}
	state, done, err := s.cluster.watch(ctx, out, s.job, s.untilRunning(false))
	switch {
	case resumed && rest.Unreachable(err):
		return false, "Flink does not answer: " + err.Error(), nil
	case err != nil:
		return false, "", err
	case !done:
		return false, fmt.Sprintf("job %s is %s", s.job, state), nil
	}
	return true, "", report(out, job{s.job, s.cluster.name(ctx, s.job), state})
}

// start starts the job unless the cluster has it.
func (s *jarStep) start(ctx context.Context, out *action.Output) error {
	_, err := s.cluster.state(ctx, s.job)
	if errors.Is(err, errUnknownJob) {
		err = s.submit(ctx, out)
	}
	s.state.Seen = err == nil
	return err
}

func (s *jarStep) submit(ctx context.Context, out *action.Output) error {
	jar, err := s.findJar(ctx)
	if err != nil {
		return err
	}
	settings := map[string]string{"pipeline.name": s.title(s.run) + " [" + s.run.Key + "]"}
	maps.Copy(settings, s.settings())
	body := map[string]any{"jobId": s.job, "flinkConfiguration": settings}
	if s.EntryClass != "" {
		body["entryClass"] = s.EntryClass
	}
	if len(s.Args) > 0 {
		body["programArgsList"] = s.Args
	}
	if s.Parallelism > 0 {
		body["parallelism"] = s.Parallelism
	}
	if s.FromSavepoint != "" {
		body["savepointPath"], body["allowNonRestoredState"] = s.FromSavepoint, s.SkipState
	}
	err = s.cluster.api.Do(ctx, http.MethodPost, []string{"jars", jar, "run"}, nil, body, nil)
	if e, ok := errors.AsType[*rest.Error](err); ok && !rest.Unreachable(err) {
		return fmt.Errorf("the cluster does not start the jar: %s", reason(e))
	}
	if rest.Unreachable(err) {
		// The main method of the jar runs before the answer. It may have
		// started the job.
		if _, seen := s.cluster.state(ctx, s.job); seen != nil {
			return err
		}
		err = nil
	}
	if err == nil {
		s.cluster.started(out, s.job, s.Jar)
	}
	return err
}

// findJar is the id of the newest uploaded jar with the name.
func (s *jarStep) findJar(ctx context.Context) (string, error) {
	type file struct {
		ID       string `json:"id"`
		Name     string `json:"name"`
		Uploaded int64  `json:"uploaded"`
	}
	var answer struct {
		Files []file `json:"files"`
	}
	if err := s.cluster.api.Do(ctx, http.MethodGet, []string{"jars"}, nil, nil, &answer); err != nil {
		return "", err
	}
	slices.SortFunc(answer.Files, func(a, b file) int { return cmp.Compare(b.Uploaded, a.Uploaded) })
	var names []string
	for _, f := range answer.Files {
		if f.Name == s.Jar || f.ID == s.Jar {
			return f.ID, nil
		}
		names = append(names, f.Name)
	}
	if len(names) == 0 {
		return "", fmt.Errorf("the cluster has no jar %q, and no other one: upload it under Submit New Job in Flink's web interface", s.Jar)
	}
	slices.Sort(names)
	return "", fmt.Errorf("the cluster has no jar %q. It has %s", s.Jar, strings.Join(slices.Compact(names), ", "))
}

func (s *jarStep) Stop(ctx context.Context) error { return s.cluster.cancel(ctx, s.job) }
