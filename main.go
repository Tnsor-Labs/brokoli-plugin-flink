// brokoli-plugin-flink runs SQL scripts and jars on an Apache Flink cluster as
// steps of a Brokoli pipeline.
package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"

	"github.com/Tnsor-Labs/brokoli-plugin-flink/internal/action"
	"github.com/Tnsor-Labs/brokoli-plugin-flink/internal/flink"
)

const version = "0.1.0"

func main() {
	command := ""
	if len(os.Args) > 1 {
		command = os.Args[len(os.Args)-1]
	}
	if err := run(command); err != nil {
		emit(map[string]any{"type": "error", "message": err.Error()})
		os.Exit(1)
	}
}

func run(command string) error {
	switch command {
	case "spec":
		emit(spec())
		return nil
	case "check":
		emit(map[string]any{"type": "status", "status": "ok"})
		return nil
	case "validate":
		return validate()
	case "run", "stop":
		return action.Main(command, open)
	}
	return fmt.Errorf("unknown command %q", command)
}

func spec() map[string]any {
	node := func(kind, name, description string) map[string]any {
		return map[string]any{"type": kind, "kind": "action", "display_name": name, "description": description, "connections": true, "validates": true}
	}
	return map[string]any{
		"protocol_version": 1, "name": "flink", "version": version,
		"description": "Run SQL and jars on an Apache Flink cluster",
		"node_types": []any{
			node(flink.SQLType, "Flink SQL", "Run a SQL script on the SQL Gateway and wait for its jobs"),
			node(flink.JarType, "Flink job", "Run an uploaded jar and wait for its job"),
		},
	}
}

// open tells the two node types apart by what they cannot do without, because
// a request does not name the type.
func open(req *action.Request, state json.RawMessage) (action.Step, error) {
	var has struct{ SQL, Jar *json.RawMessage }
	if err := json.Unmarshal(req.Config, &has); err != nil {
		return nil, fmt.Errorf("the config of the step: %w", err)
	}
	switch {
	case has.SQL != nil:
		return flink.OpenSQL(req, state)
	case has.Jar != nil:
		return flink.OpenJar(req, state)
	}
	return nil, errors.New("the config has neither sql, for a Flink SQL step, nor jar, for a Flink job")
}

func validate() error {
	var request struct {
		Nodes []struct {
			ID     string          `json:"id"`
			Type   string          `json:"type"`
			Config json.RawMessage `json:"config"`
		} `json:"nodes"`
	}
	if err := json.NewDecoder(os.Stdin).Decode(&request); err != nil {
		return err
	}
	for _, n := range request.Nodes {
		if err := flink.Problem(n.Type, n.Config); err != nil {
			emit(map[string]any{"type": "problem", "node_id": n.ID, "message": err.Error()})
		}
	}
	return nil
}

func emit(v any) { _ = json.NewEncoder(os.Stdout).Encode(v) }
