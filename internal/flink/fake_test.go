package flink

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
)

// fake is a Flink cluster and its SQL Gateway, as far as the steps use them.
// Its answers are those of Flink 2.3.
type fake struct {
	mu       sync.Mutex
	url      string
	gateway  string            // if it is not at url
	down     map[string]int    // answers for paths that start so
	sessions map[string]bool   // the open ones
	given    []string          // statements, in order
	ops      map[string]string // operation: statement
	jobs     map[string]*job
	slow     int // how often a result is not ready
	conf     map[string]string
	jars     []map[string]any
	started  map[string]any // the last body of a jar
	calls    []string
}

func newFake(t *testing.T) *fake {
	f := &fake{down: map[string]int{}, sessions: map[string]bool{}, ops: map[string]string{}, jobs: map[string]*job{}}
	server := httptest.NewServer(f)
	t.Cleanup(server.Close)
	f.url = server.URL
	return f
}

func trace(message string) map[string]any {
	return map[string]any{"errors": []string{"Internal server error.", "<Exception on server side:\norg.x.Gateway: outer\n\tat org.x.Y\nCaused by: org.x.Inner: " + message + "\n\tat org.x.Z\n"}}
}

func (f *fake) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, r.Method+" "+r.URL.Path)
	answer := func(code int, v any) { w.WriteHeader(code); _ = json.NewEncoder(w).Encode(v) }
	for prefix, code := range f.down {
		if strings.HasPrefix(r.Method+" "+r.URL.Path, prefix) {
			answer(code, "away")
			return
		}
	}
	var body map[string]any
	_ = json.NewDecoder(r.Body).Decode(&body)
	p := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
	switch {
	case p[0] == "v2" && len(p) == 2:
		f.conf = map[string]string{}
		for k, v := range body["properties"].(map[string]any) {
			f.conf[k] = v.(string)
		}
		id := fmt.Sprintf("s%d", len(f.sessions)+1)
		f.sessions[id] = true
		answer(200, map[string]string{"sessionHandle": id})
	case p[0] == "v2" && !f.sessions[p[2]]:
		answer(500, trace("Session '"+p[2]+"' does not exist."))
	case p[0] == "v2" && r.Method == http.MethodDelete:
		f.sessions[p[2]] = false
		answer(200, map[string]string{"status": "CLOSED"})
	case p[0] == "v2" && p[3] == "statements":
		id, sql := fmt.Sprintf("o%d", len(f.ops)+1), body["statement"].(string)
		f.given, f.ops[id] = append(f.given, sql), sql
		if strings.HasPrefix(sql, "INSERT") {
			f.jobs["j-"+id] = &job{"j-" + id, body["executionConfig"].(map[string]any)["pipeline.name"].(string), running}
		}
		answer(200, map[string]string{"operationHandle": id})
	case p[0] == "v2" && p[3] == "operations" && p[5] == "result":
		f.result(answer, p[2], p[4], p[6])
	case p[0] == "v2":
		answer(200, map[string]any{})
	case r.URL.Path == "/jobs/overview":
		all := []job{}
		for _, j := range f.jobs {
			all = append(all, *j)
		}
		answer(200, map[string]any{"jobs": all})
	case p[0] == "jobs" && f.jobs[p[1]] == nil && len(p) == 3 && p[2] == "status":
		answer(500, trace("org.x.FlinkJobNotFoundException: Could not find Flink job ("+p[1]+")"))
	case p[0] == "jobs" && f.jobs[p[1]] == nil:
		answer(404, map[string]any{"errors": []string{"org.x.NotFoundException: Job " + p[1] + " not found"}})
	case p[0] == "jobs" && len(p) == 3 && p[2] == "status":
		answer(200, map[string]string{"status": f.jobs[p[1]].State})
	case p[0] == "jobs" && len(p) == 3:
		answer(200, map[string]any{"exceptionHistory": map[string]any{"entries": []any{map[string]string{"stacktrace": "org.x.JobException: outer\nCaused by: org.x.E: no such column"}}}})
	case p[0] == "jobs" && r.Method == http.MethodPatch:
		if j := f.jobs[p[1]]; j.ended() {
			answer(409, trace("already ended"))
		} else {
			j.State = canceled
			answer(202, map[string]any{})
		}
	case p[0] == "jobs":
		answer(200, f.jobs[p[1]])
	case r.URL.Path == "/jars":
		answer(200, map[string]any{"files": f.jars})
	case p[0] == "jars" && body["entryClass"] == "wrong":
		answer(500, trace("no such class"))
	case p[0] == "jars" && f.jobs[body["jobId"].(string)] != nil:
		answer(500, trace("Job has already been submitted."))
	case p[0] == "jars":
		body["jar"], f.started = p[1], body
		id := body["jobId"].(string)
		f.jobs[id] = &job{id, "named by the program", running}
		answer(200, map[string]string{"jobid": id})
	}
}

func (f *fake) result(answer func(int, any), session, op, token string) {
	next := func(n int) string {
		return fmt.Sprintf("/v2/sessions/%s/operations/%s/result/%d?rowFormat=JSON", session, op, n)
	}
	if f.slow > 0 {
		f.slow--
		answer(200, map[string]any{"resultType": "NOT_READY", "nextResultUri": next(0)})
		return
	}
	result := func(kind string, fields ...any) map[string]any {
		columns := []any{}
		for i := range fields {
			typ := "INTEGER"
			if fields[i] == "AQI=" {
				typ = "VARBINARY"
			}
			columns = append(columns, map[string]any{"name": string(rune('z' - i)), "logicalType": map[string]string{"type": typ}})
		}
		return map[string]any{"columns": columns, "data": []any{map[string]any{"kind": kind, "fields": fields}}}
	}
	sql, n := f.ops[op], must(strconv.Atoi(token))
	page := map[string]any{"resultType": "PAYLOAD", "resultKind": "SUCCESS_WITH_CONTENT", "nextResultUri": next(n + 1)}
	switch {
	case strings.HasPrefix(sql, "WRONG"):
		answer(500, trace("there is no table `t`"))
		return
	case strings.HasPrefix(sql, "INSERT"):
		page["jobID"], page["results"] = "j-"+op, result("INSERT", "j-"+op)
	case strings.HasPrefix(sql, "SELECT CHANGES"):
		page["jobID"], page["isQueryResult"], page["results"] = "q", true, result("UPDATE_BEFORE", 1)
	case strings.HasPrefix(sql, "SELECT"):
		page["jobID"], page["isQueryResult"], page["results"] = "q", true, result("INSERT", json.Number("9007199254740993"), nil, "AQI=", n)
		if n == 2 {
			page["resultType"] = "EOS"
			page["results"].(map[string]any)["data"] = []any{}
			delete(page, "nextResultUri")
		}
	default:
		page["resultKind"], page["results"] = "SUCCESS", result("INSERT", "OK")
	}
	answer(200, page)
}

func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}
