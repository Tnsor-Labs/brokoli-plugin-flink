package flink

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/Tnsor-Labs/brokoli-plugin-flink/internal/action"
)

func TestProblem(t *testing.T) {
	for _, c := range []struct{ node, config, want string }{
		{SQLType, `{"conn_id":"f","sql":"SELECT 1","timeout":600,"max_retries":1}`, ""},
		{SQLType, `{"conn_id":"f","sql":"SELECT 1","mode":"${param.mode}","until":"${param.until}"}`, ""},
		{SQLType, `{"conn_id":"f","sql":"SELECT 1","conf":{"parallelism.default":4,"a.b":true,"c":"d"}}`, ""},
		{SQLType, `{"conn_id":"f","sql":" -- nothing"}`, "no statement"},
		{SQLType, `{"conn_id":"f","sql":"SELECT 1","mode":"fast"}`, `not "fast"`},
		{SQLType, `{"conn_id":"f","sql":"SELECT 1","until":"later"}`, `not "later"`},
		{SQLType, `{"conn_id":"f","sql":"SELECT 1","modee":"batch"}`, `"modee"`},
		{SQLType, `{"sql":"SELECT 1"}`, "conn_id is missing"},
		{JarType, `{"conn_id":"f","jar":"a.jar","args":["--day",7,"${param.day}"],"parallelism":"${param.p}"}`, ""},
		{JarType, `{"conn_id":"f","jar":"a.jar","parallelism":"4","from_savepoint":"s3://x","allow_non_restored_state":"true"}`, ""},
		{JarType, `{"conn_id":"f","jar":"a.jar","parallelism":"many"}`, "not a whole number"},
		{JarType, `{"conn_id":"f","jar":"a.jar","parallelism":-1}`, "parallelism"},
		{JarType, `{"conn_id":"f","jar":"a.jar","allow_non_restored_state":true}`, "from_savepoint"},
		{JarType, `{"conn_id":"f","jar":"a.jar","from_savepoint":"x","allow_non_restored_state":"maybe"}`, "not true or false"},
		{JarType, `{"conn_id":"f"}`, "jar is missing"},
	} {
		err := Problem(c.node, json.RawMessage(c.config))
		if c.want == "" && err != nil || c.want != "" && (err == nil || !strings.Contains(err.Error(), c.want)) {
			t.Errorf("%s: %v, want %q", c.config, err, c.want)
		}
	}
}

func TestClients(t *testing.T) {
	for _, c := range []struct {
		connection       action.Connection
		cluster, gateway string
	}{
		{action.Connection{Host: "flink"}, "https://flink:8081/x", "https://flink:8083/x"},
		{action.Connection{Host: "flink", Port: 443}, "https://flink:443/x", "https://flink:8083/x"},
		{action.Connection{Host: "http://flink", Port: 9000}, "http://flink:9000/x", "http://flink:8083/x"},
		{action.Connection{Host: "http://flink:9000/proxy", Port: 1}, "http://flink:9000/proxy/x", "http://flink:8083/proxy/x"},
		{action.Connection{Host: "http://flink", Extra: map[string]any{"sql_gateway": "https://sql:1"}}, "http://flink:8081/x", "https://sql:1/x"},
	} {
		cluster, gateway, err := clients(c.connection)
		if err != nil {
			t.Fatal(err)
		}
		if got := cluster.api.URL("x"); got != c.cluster {
			t.Errorf("%+v: the cluster is at %s", c.connection, got)
		}
		if got := gateway.URL("x"); got != c.gateway {
			t.Errorf("%+v: the gateway is at %s", c.connection, got)
		}
	}
	for _, bad := range []action.Connection{{Host: "ftp://flink"}, {Host: "a", Extra: map[string]any{"sql_gateway": "sql:8083"}}} {
		if _, _, err := clients(bad); err == nil {
			t.Errorf("%+v is taken for an address", bad)
		}
	}
}
