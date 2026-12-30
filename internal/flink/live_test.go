package flink

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// live is a real cluster: scripts/flink.sh starts one and prints the
// variables. Without them these tests are skipped.
func live(t *testing.T) *fake {
	cluster, gateway := os.Getenv("BROKOLI_TEST_FLINK"), os.Getenv("BROKOLI_TEST_FLINK_SQL")
	if cluster == "" || gateway == "" {
		t.Skip("BROKOLI_TEST_FLINK and BROKOLI_TEST_FLINK_SQL are not set")
	}
	return &fake{url: cluster, gateway: gateway}
}

func (a *attempt) unique() *attempt {
	a.key = fmt.Sprintf("%s:%d", a.t.Name(), time.Now().UnixNano())
	a.t.Cleanup(func() { _ = a.step().Stop(context.WithoutCancel(a.t.Context())) })
	return a
}

// until looks until the step is done or fails.
func (a *attempt) until() ([]string, error) {
	a.t.Helper()
	for deadline := time.Now().Add(time.Minute); time.Now().Before(deadline); time.Sleep(200 * time.Millisecond) {
		if done, _, err := a.look(); done || err != nil {
			return a.records(), err
		}
	}
	a.t.Fatal("it is not done after a minute")
	return nil, nil
}

func (a *attempt) stateOfJobs() string {
	a.t.Helper()
	var states []string
	var step *cluster
	switch s := a.step().(type) {
	case *sqlStep:
		step = &s.cluster
	case *jarStep:
		return must(s.cluster.state(a.t.Context(), s.job))
	}
	for _, j := range must(step.jobsNamed(a.t.Context(), "["+a.key+"]")) {
		states = append(states, j.State)
	}
	return strings.Join(states, " ")
}

const tables = "CREATE TABLE src (a INT) WITH ('connector' = 'datagen', 'number-of-rows' = '%d', 'rows-per-second' = '%d'," +
	" 'fields.a.kind' = 'sequence', 'fields.a.start' = '1', 'fields.a.end' = '%[1]d');\n" +
	"CREATE TABLE hole (a INT) WITH ('connector' = 'blackhole');\n"

func TestLiveSQL(t *testing.T) {
	f := live(t)
	for script, want := range map[string]string{
		"SELECT 1 AS a, CAST(9007199254740993 AS BIGINT) AS b, X'0102' AS c, CAST(NULL AS INT) AS d, 'it''s; ok' AS e -- end;": `{"a":1,"b":9007199254740993,"c":{"$brokoli:bytes":"AQI="},"d":null,"e":"it's; ok"}`,
		fmt.Sprintf(tables, 5, 5) + "INSERT INTO hole SELECT a FROM src; SELECT SUM(a) AS total FROM src":                      `{"total":15}`,
		"SHOW CATALOGS": `{"catalog name":"default_catalog"}`,
	} {
		got, err := f.attempt(t, openSQL, map[string]any{"sql": script}).unique().until()
		if err != nil || strings.Join(got, "") != want {
			t.Errorf("%s\ngives %q, %v\nwant %s", script, got, err, want)
		}
	}
	got, err := f.attempt(t, openSQL, map[string]any{"sql": fmt.Sprintf(tables, 5, 5) +
		"EXECUTE STATEMENT SET BEGIN INSERT INTO hole VALUES (1); INSERT INTO hole SELECT CASE WHEN a > 1 THEN 1 ELSE 2 END FROM src; END;"}).unique().until()
	if err != nil || len(got) != 1 || !strings.Contains(got[0], `"FINISHED"`) {
		t.Errorf("a statement set gives %q, %v", got, err)
	}
}

func TestLiveErrors(t *testing.T) {
	f := live(t)
	for script, want := range map[string]string{
		"CREATE TABLE t (a INT) WITH ('connector' = 'blackhole'); SELEC 1": "statement 2 of 2: Non-query expression",
		"SELECT * FROM nope": "Object 'nope' not found",
		"SELECT 1/0":         "Division by zero",
		fmt.Sprintf(tables, 5, 5) + "INSERT INTO hole SELECT CAST('x' || CAST(a AS STRING) AS INT) FROM src": "For input string: 'x1'",
	} {
		_, err := f.attempt(t, openSQL, map[string]any{"sql": script, "conf": map[string]any{"restart-strategy.type": "none"}}).unique().until()
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s\ngives %v\nwant %s", script, err, want)
		}
	}
}

func TestLiveStop(t *testing.T) {
	f := live(t)
	a := f.attempt(t, openSQL, map[string]any{"sql": fmt.Sprintf(tables, 900, 1) + "INSERT INTO hole SELECT a FROM src"}).unique()
	b := f.attempt(t, openSQL, map[string]any{"mode": "streaming", "sql": "CREATE TABLE src (a INT) WITH ('connector' = 'datagen', 'rows-per-second' = '1'); " +
		"CREATE TABLE hole (a INT) WITH ('connector' = 'blackhole'); INSERT INTO hole SELECT a FROM src"}).unique()
	if _, err := b.until(); err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(30 * time.Second); a.stateOfJobs() != running; time.Sleep(200 * time.Millisecond) {
		if _, _, err := a.look(); err != nil || time.Now().After(deadline) {
			t.Fatal(err, a.stateOfJobs())
		}
	}
	a.state = nil
	a.waits("") // another process, for the same attempt
	if got := a.stateOfJobs(); got != running {
		t.Fatalf("the jobs of the attempt are %s", got)
	}
	if err := a.step().Stop(t.Context()); err != nil {
		t.Fatal(err)
	}
	time.Sleep(2 * time.Second)
	if a.stateOfJobs() != canceled || b.stateOfJobs() != running {
		t.Errorf("the stopped one is %s, the other %s", a.stateOfJobs(), b.stateOfJobs())
	}
}

// Of the examples that come with Flink, in the folder BROKOLI_TEST_FLINK_JARS.
func TestLiveJar(t *testing.T) {
	f := live(t)
	jars := os.Getenv("BROKOLI_TEST_FLINK_JARS")
	if jars == "" {
		t.Skip("BROKOLI_TEST_FLINK_JARS is not set")
	}
	for _, name := range []string{"WordCount.jar", "TopSpeedWindowing.jar"} {
		upload(t, f.url, filepath.Join(jars, name))
	}
	words := f.attempt(t, openJar, map[string]any{"jar": "WordCount.jar", "args": []any{"--execution-mode", "BATCH"}, "parallelism": 2}).unique()
	for range 2 { // the second time it is there already
		if got, err := words.until(); err != nil || len(got) != 1 || !strings.Contains(got[0], jobID(words.key)) {
			t.Errorf("%q, %v", got, err)
		}
		words.state = nil
	}
	endless := f.attempt(t, openJar, map[string]any{"jar": "TopSpeedWindowing.jar", "until": "running"}).unique()
	if _, err := endless.until(); err != nil {
		t.Fatal(err)
	}
	if err := endless.step().Stop(t.Context()); err != nil {
		t.Fatal(err)
	}
	time.Sleep(2 * time.Second)
	if got := endless.stateOfJobs(); got != canceled {
		t.Errorf("the stopped job is %s", got)
	}
	for want, config := range map[string]map[string]any{
		"ClassNotFoundException":  {"jar": "WordCount.jar", "entry_class": "a.B"},
		"savepoint":               {"jar": "TopSpeedWindowing.jar", "from_savepoint": "file:///nope"},
		"the cluster has no jar ": {"jar": "Nope.jar"},
	} {
		if _, err := f.attempt(t, openJar, config).unique().until(); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%v gives %v, want %s", config, err, want)
		}
	}
}

func upload(t *testing.T, cluster, path string) {
	t.Helper()
	var body bytes.Buffer
	form := multipart.NewWriter(&body)
	_, _ = must(form.CreateFormFile("jarfile", filepath.Base(path))).Write(must(os.ReadFile(path)))
	_ = form.Close()
	resp := must(http.Post(cluster+"/jars/upload", form.FormDataContentType(), &body))
	defer resp.Body.Close()
	if answer := must(io.ReadAll(resp.Body)); resp.StatusCode != http.StatusOK || !json.Valid(answer) {
		t.Fatalf("upload: %s %s", resp.Status, answer)
	}
}
