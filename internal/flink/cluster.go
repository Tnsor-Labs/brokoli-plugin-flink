// Package flink runs jobs on an Apache Flink cluster over its REST API and
// its SQL Gateway.
package flink

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"

	"github.com/Tnsor-Labs/brokoli-plugin-flink/internal/action"
	"github.com/Tnsor-Labs/brokoli-plugin-flink/internal/rest"
)

// job is a job as the overview lists it.
type job struct {
	ID    string `json:"jid"`
	Name  string `json:"name"`
	State string `json:"state"`
}

// The states in which a job stays. SUSPENDED is not one: another JobManager
// takes such a job over.
const (
	finished = "FINISHED"
	failed   = "FAILED"
	canceled = "CANCELED"
	running  = "RUNNING"
)

func (j job) ended() bool { return slices.Contains([]string{finished, failed, canceled}, j.State) }

type cluster struct{ api *rest.Client }

// clients are the cluster that a connection leads to and its SQL Gateway.
func clients(c action.Connection) (cluster, *rest.Client, error) {
	headers := map[string]string{}
	if h, ok := c.Extra["headers"].(map[string]any); ok {
		for name, value := range h {
			headers[name] = fmt.Sprint(value)
		}
	}
	address := baseURL(c.Host, cmp.Or(c.Port, 8081))
	api, err := rest.New(address, c.Login, c.Password, headers)
	if err != nil {
		return cluster{}, nil, fmt.Errorf("the host of the connection: %w", err)
	}
	gateway, _ := c.Extra["sql_gateway"].(string)
	if gateway == "" { // beside the cluster, at the port that it has by default
		u, _ := url.Parse(address)
		u.Host = net.JoinHostPort(u.Hostname(), "8083")
		gateway = u.String()
	}
	sql, err := rest.New(gateway, c.Login, c.Password, headers)
	if err != nil {
		return cluster{}, nil, fmt.Errorf("sql_gateway in the extra of the connection: %w", err)
	}
	return cluster{api}, sql, nil
}

// baseURL is host as an address. Without a scheme it is https, as for every
// HTTP connection, so that a password does not go out in the clear by mistake.
func baseURL(host string, port int) string {
	if strings.Contains(host, "://") {
		if u, err := url.Parse(host); err == nil && u.Port() == "" && u.Path == "" && u.Host != "" {
			u.Host = net.JoinHostPort(u.Hostname(), strconv.Itoa(port))
			return u.String()
		}
		return host
	}
	return "https://" + net.JoinHostPort(host, strconv.Itoa(port))
}

var errUnknownJob = errors.New("the cluster does not know the job")

// state is the state of a job as it is now. The page of the job, which also
// has its name, may be some seconds old (web.refresh-interval).
func (c cluster) state(ctx context.Context, id string) (string, error) {
	var answer struct {
		Status string `json:"status"`
	}
	err := c.api.Do(ctx, http.MethodGet, []string{"jobs", id, "status"}, nil, nil, &answer)
	// Not a 404, but a 500 with the exception.
	if e, ok := errors.AsType[*rest.Error](err); ok && (e.Status == http.StatusNotFound || strings.Contains(e.Body, "JobNotFoundException")) {
		err = errUnknownJob
	}
	return answer.Status, err
}

func (c cluster) name(ctx context.Context, id string) string {
	var j job
	_ = c.api.Do(ctx, http.MethodGet, []string{"jobs", id}, nil, nil, &j) // only a name
	return j.Name
}

// jobsNamed are the jobs whose name has part in it.
func (c cluster) jobsNamed(ctx context.Context, part string) ([]job, error) {
	var all struct {
		Jobs []job `json:"jobs"`
	}
	err := c.api.Do(ctx, http.MethodGet, []string{"jobs", "overview"}, nil, nil, &all)
	return slices.DeleteFunc(all.Jobs, func(j job) bool { return !strings.Contains(j.Name, part) }), err
}

// cancel asks for the end of a job. One that has ended or is not known needs
// none.
func (c cluster) cancel(ctx context.Context, id string) error {
	err := c.api.Do(ctx, http.MethodPatch, []string{"jobs", id}, url.Values{"mode": {"cancel"}}, nil, nil)
	if rest.IsStatus(err, http.StatusNotFound, http.StatusConflict) {
		return nil
	}
	return err
}

// failure is why a job failed: the innermost cause, and the whole trace.
func (c cluster) failure(ctx context.Context, id string) (reason, trace string) {
	var answer struct {
		History struct {
			Entries []struct {
				Trace string `json:"stacktrace"`
			} `json:"entries"`
		} `json:"exceptionHistory"`
	}
	if err := c.api.Do(ctx, http.MethodGet, []string{"jobs", id, "exceptions"}, nil, nil, &answer); err != nil || len(answer.History.Entries) == 0 {
		return "Flink gives no reason", ""
	}
	trace = answer.History.Entries[0].Trace
	return cause(trace), trace
}

// reason is what an error answer says. Its JSON has Java stack traces, and in
// them the text of other such answers.
func reason(e *rest.Error) string {
	return cause(strings.NewReplacer(`\n`, "\n", `\t`, "\t", `\"`, `"`).Replace(e.Body))
}

// cause is the innermost cause of a Java stack trace, without the class if it
// has a message.
func cause(trace string) string {
	last, _, _ := strings.Cut(strings.TrimSpace(trace), "\n")
	for line := range strings.Lines(trace) {
		if _, c, ok := strings.Cut(line, "Caused by: "); ok && strings.TrimSpace(c) != "" {
			last = strings.TrimSpace(c)
		}
	}
	class, message, ok := strings.Cut(last, ": ")
	// java.lang.ClassNotFoundException: a.B says nothing without its class.
	if message = strings.TrimSpace(message); ok && !strings.Contains(class, " ") && strings.Contains(message, " ") {
		return message
	}
	return last
}

// watch looks at a job that a step waits for, until it has ended or, for one
// that does not end, runs.
func (c cluster) watch(ctx context.Context, out *action.Output, id string, untilRunning bool) (state string, done bool, err error) {
	state, err = c.state(ctx, id)
	if err != nil {
		if errors.Is(err, errUnknownJob) {
			err = fmt.Errorf("%w %s any more: it was restarted, or keeps its ended jobs for a short time only (jobstore.expiration-time)", err, id)
		}
		return state, false, err
	}
	switch {
	case state == finished || untilRunning && state == running:
		return state, true, nil
	case state == failed:
		reason, trace := c.failure(ctx, id)
		if trace != "" {
			out.Log("error", trace)
		}
		return state, false, fmt.Errorf("job %s failed: %s", id, reason)
	case state == canceled:
		return state, false, fmt.Errorf("job %s was cancelled in Flink", id)
	}
	return state, false, nil
}

func (c cluster) started(out *action.Output, id, what string) {
	out.Log("info", fmt.Sprintf("started job %s for %s: %s/#/job/running/%s/overview", id, what, strings.TrimSuffix(c.api.URL(), "/"), id))
}

// report makes the jobs of a step its output.
func report(out *action.Output, jobs ...job) error {
	for _, j := range jobs {
		if err := out.Record(action.Field{Name: "job_id", Value: j.ID}, action.Field{Name: "name", Value: j.Name}, action.Field{Name: "state", Value: j.State}); err != nil {
			return err
		}
	}
	return nil
}
