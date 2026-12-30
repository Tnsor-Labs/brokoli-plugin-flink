package flink

import (
	"bytes"
	"cmp"
	"encoding/json"
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/Tnsor-Labs/brokoli-plugin-flink/internal/action"
)

// attempt is one attempt of a step. Every look is made by another process, as
// far as the step can tell.
type attempt struct {
	t      *testing.T
	f      *fake
	open   action.Open
	config map[string]any
	key    string
	state  json.RawMessage
	out    bytes.Buffer
}

func (f *fake) attempt(t *testing.T, open action.Open, config map[string]any) *attempt {
	config["conn_id"] = "flink"
	return &attempt{t: t, f: f, open: open, config: config, key: "run:node:0"}
}

func (a *attempt) step() action.Step {
	a.t.Helper()
	step, err := a.open(&action.Request{
		Config:      must(json.Marshal(a.config)),
		Connections: map[string]action.Connection{"flink": {Host: a.f.url, Extra: map[string]any{"sql_gateway": cmp.Or(a.f.gateway, a.f.url)}}},
		Run:         action.Run{PipelineID: "p", NodeID: "n", Key: a.key},
	}, a.state)
	if err != nil {
		a.t.Fatal(err)
	}
	return step
}

func (a *attempt) look() (bool, string, error) {
	a.t.Helper()
	step := a.step()
	a.out.Reset()
	out := action.NewOutput(&a.out)
	done, message, err := step.Look(a.t.Context(), out)
	_ = out.Flush()
	a.state = must(json.Marshal(step.State()))
	return done, message, err
}

func (a *attempt) waits(for_ string) {
	a.t.Helper()
	if done, message, err := a.look(); done || err != nil || !strings.Contains(message, for_) {
		a.t.Fatalf("done %v, %q, %v; want it to wait for %q", done, message, err, for_)
	}
}

func (a *attempt) fails(with string) {
	a.t.Helper()
	if done, message, err := a.look(); done || err == nil || !strings.Contains(err.Error(), with) {
		a.t.Fatalf("done %v, %q, %v; want the error %q", done, message, err, with)
	}
}

// ends looks for the last time, and returns the records.
func (a *attempt) ends() []string {
	a.t.Helper()
	if done, message, err := a.look(); !done || err != nil {
		a.t.Fatalf("done %v, %q, %v", done, message, err)
	}
	return a.records()
}

// records are the data of the records of the last look.
func (a *attempt) records() (records []string) {
	for line := range strings.Lines(a.out.String()) {
		var l struct {
			Type string
			Data json.RawMessage
		}
		if _ = json.Unmarshal([]byte(line), &l); l.Type == "record" {
			records = append(records, string(l.Data))
		}
	}
	return records
}

func (f *fake) set(id, state string) { f.mu.Lock(); f.jobs[id].State = state; f.mu.Unlock() }

func (f *fake) countJobs() int { f.mu.Lock(); defer f.mu.Unlock(); return len(f.jobs) }

func TestAStatementWaitsForTheJobOfTheOneBefore(t *testing.T) {
	f := newFake(t)
	a := f.attempt(t, OpenSQL, map[string]any{"sql": "CREATE TABLE t; INSERT INTO t SELECT 1; INSERT INTO u SELECT 2;", "conf": map[string]any{"x": 1}})
	a.waits("job j-o2 of statement 2/3 is RUNNING")
	a.waits("job j-o2 of statement 2/3")
	if len(f.given) != 2 {
		t.Fatalf("%q ran before the job was done", f.given)
	}
	f.set("j-o2", finished)
	a.waits("job j-o3 of statement 3/3")
	f.set("j-o3", finished)
	want := []string{`{"job_id":"j-o2","name":"n 2/3 [run:node:0]","state":"FINISHED"}`, `{"job_id":"j-o3","name":"n 3/3 [run:node:0]","state":"FINISHED"}`}
	if got := a.ends(); !slices.Equal(got, want) {
		t.Errorf("records %q", got)
	}
	if f.conf["execution.runtime-mode"] != "batch" || f.conf["x"] != "1" {
		t.Errorf("the session has %v", f.conf)
	}
	if f.sessions["s1"] {
		t.Error("the session is still open")
	}
}

func TestTheRowsOfTheLastQueryAreTheOutput(t *testing.T) {
	f := newFake(t)
	a := f.attempt(t, OpenSQL, map[string]any{"sql": "INSERT INTO t SELECT 1; SELECT 0; SELECT * FROM t"})
	a.waits("j-o1")
	f.set("j-o1", finished)
	f.slow = 1
	a.waits("statement 2/3 is running")
	row := func(n string) string {
		return `{"z":9007199254740993,"y":null,"x":{"$brokoli:bytes":"AQI="},"w":` + n + `}`
	}
	if got := a.ends(); !slices.Equal(got, []string{row("0"), row("1")}) {
		t.Errorf("records %q", got)
	}

	f.attempt(t, OpenSQL, map[string]any{"sql": "SELECT CHANGES"}).fails("use the mode batch")
	if got := f.attempt(t, OpenSQL, map[string]any{"sql": "CREATE TABLE t"}).ends(); got != nil {
		t.Errorf("a statement without a result has %q", got)
	}
}

func TestAStreamingJobIsDoneWhenItRuns(t *testing.T) {
	for _, c := range []struct {
		config map[string]any
		ends   bool
	}{
		{map[string]any{"mode": "streaming"}, true},
		{map[string]any{"conf": map[string]any{"execution.runtime-mode": "STREAMING"}}, true},
		{map[string]any{"mode": "streaming", "until": "finished"}, false},
		{map[string]any{"until": "running"}, true},
		{map[string]any{}, false},
	} {
		c.config["sql"] = "INSERT INTO t SELECT 1"
		done, _, err := newFake(t).attempt(t, OpenSQL, c.config).look()
		if done != c.ends || err != nil {
			t.Errorf("%v: done %v, %v", c.config, done, err)
		}
	}
}

func TestAnAttemptMadeAgainGoesOnWithItsJob(t *testing.T) {
	f := newFake(t)
	first := f.attempt(t, OpenSQL, map[string]any{"sql": "INSERT INTO t SELECT 1"})
	first.waits("j-o1")
	again := f.attempt(t, OpenSQL, map[string]any{"sql": "INSERT INTO t SELECT 1"})
	again.waits("j-o1")
	other := f.attempt(t, OpenSQL, map[string]any{"sql": "INSERT INTO t SELECT 1"})
	other.key = "run:node:1"
	other.waits("j-o2")

	f.jars = []map[string]any{{"id": "1_a.jar", "name": "a.jar", "uploaded": 1}, {"id": "2_a.jar", "name": "a.jar", "uploaded": 2}}
	for range 2 {
		f.attempt(t, OpenJar, map[string]any{"jar": "a.jar"}).waits("RUNNING")
	}
	if n := f.countJobs(); n != 3 {
		t.Errorf("%d jobs, want one for each attempt and one for the jar", n)
	}
}

func TestStopLeavesNothingOfTheAttempt(t *testing.T) {
	f := newFake(t)
	a := f.attempt(t, OpenSQL, map[string]any{"sql": "INSERT INTO t SELECT 1; SELECT 1"})
	a.waits("j-o1")
	other := f.attempt(t, OpenSQL, map[string]any{"sql": "INSERT INTO t SELECT 1"})
	other.key = "run:node:10" // it begins like the key of the first
	other.waits("j-o2")
	a.state = nil // as if the process had been killed before it could say what it had done
	for range 2 {
		if err := a.step().Stop(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if f.jobs["j-o1"].State != canceled || f.jobs["j-o2"].State != running {
		t.Errorf("the jobs are %v and %v", f.jobs["j-o1"], f.jobs["j-o2"])
	}

	f.jars = []map[string]any{{"id": "a", "name": "a.jar"}}
	jar := f.attempt(t, OpenJar, map[string]any{"jar": "a.jar"})
	jar.waits("RUNNING")
	for range 2 {
		if err := jar.step().Stop(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if j := f.jobs[jobID(jar.key)]; j.State != canceled {
		t.Errorf("the job of the jar is %v", j)
	}
}

func TestStopCancelsAStatementThatRuns(t *testing.T) {
	f := newFake(t)
	f.slow = 1
	a := f.attempt(t, OpenSQL, map[string]any{"sql": "SELECT 1"})
	a.waits("statement 1/1 is running")
	if err := a.step().Stop(t.Context()); err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(f.calls, "POST /v2/sessions/s1/operations/o1/cancel") || f.sessions["s1"] {
		t.Errorf("calls %q, session open: %v", f.calls, f.sessions["s1"])
	}
}

func TestWhatFlinkSaysIsWrong(t *testing.T) {
	f := newFake(t)
	f.attempt(t, OpenSQL, map[string]any{"sql": "CREATE TABLE a; WRONG"}).fails("statement 2 of 2: there is no table `t`")
	a := f.attempt(t, OpenSQL, map[string]any{"sql": "INSERT INTO t SELECT 1"})
	a.waits("RUNNING")
	f.set("j-o3", failed)
	a.fails("job j-o3 failed: no such column")
	if !strings.Contains(a.out.String(), "org.x.JobException: outer") {
		t.Errorf("the log has no trace: %s", &a.out)
	}
	a = f.attempt(t, OpenSQL, map[string]any{"sql": "INSERT INTO t SELECT 1"})
	a.key = "b"
	a.waits("RUNNING")
	f.set("j-o4", canceled)
	a.fails("was cancelled in Flink")

	f.attempt(t, OpenJar, map[string]any{"jar": "a.jar"}).fails("no other one")
	f.jars = []map[string]any{{"id": "1", "name": "b.jar"}}
	f.attempt(t, OpenJar, map[string]any{"jar": "a.jar"}).fails(`It has b.jar`)
	f.attempt(t, OpenJar, map[string]any{"jar": "b.jar", "entry_class": "wrong"}).fails("the cluster does not start the jar: no such class")
}

func TestFlinkMayBeAwayForAWhile(t *testing.T) {
	f := newFake(t)
	f.down["POST /v2"] = http.StatusServiceUnavailable
	a := f.attempt(t, OpenSQL, map[string]any{"sql": "INSERT INTO t SELECT 1; SELECT 1"})
	a.fails("sql_gateway in the extra of the connection") // nothing runs yet, so there is nothing to wait for

	clear(f.down)
	a = f.attempt(t, OpenSQL, map[string]any{"sql": "INSERT INTO t SELECT 1; SELECT 1"})
	a.waits("RUNNING")
	f.down["GET /jobs"] = http.StatusBadGateway
	a.waits("Flink does not answer")
	clear(f.down)
	a.waits("RUNNING")
	f.sessions["s1"] = false
	a.fails("closed the session")

	// The last statement needs no session once its job runs.
	a = f.attempt(t, OpenSQL, map[string]any{"sql": "INSERT INTO t SELECT 1"})
	a.key = "last"
	a.waits("RUNNING")
	f.sessions["s2"] = false
	f.set("j-o2", finished)
	if got := a.ends(); len(got) != 1 {
		t.Errorf("records %q", got)
	}

	f.jars = []map[string]any{{"id": "1", "name": "a.jar"}}
	jar := f.attempt(t, OpenJar, map[string]any{"jar": "a.jar"})
	jar.waits("RUNNING")
	f.down["GET /jobs"] = http.StatusBadGateway
	jar.waits("Flink does not answer")
	clear(f.down)
	delete(f.jobs, jobID(jar.key))
	jar.fails("does not know the job")
}

// Nobody knows whether the statement ran, so it is not given again.
func TestAStatementIsNotGivenTwice(t *testing.T) {
	f := newFake(t)
	a := f.attempt(t, OpenSQL, map[string]any{"sql": "INSERT INTO t SELECT 1; INSERT INTO t SELECT 2"})
	a.waits("j-o1")
	f.set("j-o1", finished)
	f.down["POST /v2/sessions/s1/statements"] = http.StatusBadGateway
	a.fails("went away while it got the statement")
}

func TestAJarGetsItsSettings(t *testing.T) {
	f := newFake(t)
	f.jars = []map[string]any{{"id": "1_a.jar", "name": "a.jar", "uploaded": 1}, {"id": "3_a.jar", "name": "a.jar", "uploaded": 3}, {"id": "2_a.jar", "name": "a.jar", "uploaded": 2}}
	f.attempt(t, OpenJar, map[string]any{"jar": "a.jar", "entry_class": "x.Main", "args": []any{"--day", 7}, "parallelism": "4",
		"from_savepoint": "s3://sp", "allow_non_restored_state": true, "conf": map[string]any{"a": true}, "until": "running"}).ends()
	got := string(must(json.Marshal(f.started)))
	want := `{"allowNonRestoredState":true,"entryClass":"x.Main","flinkConfiguration":{"a":"true","pipeline.name":"n [run:node:0]"},` +
		`"jar":"3_a.jar","jobId":"` + jobID("run:node:0") + `","parallelism":4,"programArgsList":["--day","7"],"savepointPath":"s3://sp"}`
	if got != want {
		t.Errorf("Flink got\n%s, want\n%s", got, want)
	}
}
