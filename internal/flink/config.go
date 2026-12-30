package flink

import (
	"bytes"
	"cmp"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/Tnsor-Labs/brokoli-plugin-flink/internal/action"
)

// common is what both node types have in their config.
type common struct {
	ConnID string          `json:"conn_id"`
	Name   string          `json:"name"`
	Conf   map[string]text `json:"conf"`
	Until  string          `json:"until"`
}

// The host's own settings of a node are in its config too.
var hostSettings = []string{"timeout", "max_retries", "retry_delay", "retry_backoff", "pool", "execution", "connections"}

func (c *common) problem() error {
	if c.ConnID == "" {
		return fmt.Errorf("conn_id is missing: a saved connection to the Flink cluster")
	}
	if !oneOf(c.Until, "", "finished", "running") {
		return fmt.Errorf("until is finished or running, not %q", c.Until)
	}
	return nil
}

func (c *common) settings() map[string]string {
	settings := make(map[string]string, len(c.Conf))
	for name, value := range c.Conf {
		settings[name] = string(value)
	}
	return settings
}

// untilRunning reports whether the step is done once its job runs. A streaming
// job does not end, so that is its default.
func (c *common) untilRunning(streaming bool) bool {
	return c.Until == "running" || c.Until == "" && streaming
}

func (c *common) title(run action.Run) string { return cmp.Or(c.Name, run.NodeID) }

func (c *common) connection(req *action.Request) (action.Connection, error) {
	connection, ok := req.Connections[c.ConnID]
	if !ok {
		return connection, fmt.Errorf("the server did not send the connection %q: this plugin needs Brokoli 0.34.2 or later", c.ConnID)
	}
	return connection, nil
}

// A setting that was filled in from a parameter is a text, and one that is not
// filled in yet, when a pipeline is validated, has a reference in it.
func isReference(s string) bool { return strings.Contains(s, "${") }

func oneOf(value string, allowed ...string) bool {
	return slices.Contains(allowed, value) || isReference(value)
}

type text string

func (t *text) UnmarshalJSON(b []byte) error {
	var s string
	if json.Unmarshal(b, &s) != nil {
		s = string(b) // a number, or true
	}
	*t = text(s)
	return nil
}

type number int

func (n *number) UnmarshalJSON(b []byte) error {
	s := strings.Trim(string(b), `"`)
	if isReference(s) || s == "" || s == "null" {
		return nil
	}
	i, err := strconv.Atoi(s)
	if err != nil {
		return fmt.Errorf("%s is not a whole number", b)
	}
	*n = number(i)
	return nil
}

type flag bool

func (f *flag) UnmarshalJSON(b []byte) error {
	switch s := strings.Trim(string(b), `"`); {
	case s == "true":
		*f = true
	case s != "false" && s != "" && s != "null" && !isReference(s):
		return fmt.Errorf("%s is not true or false", b)
	}
	return nil
}

// decode reads a config and refuses a setting that it does not have, which
// would otherwise be ignored.
func decode(raw json.RawMessage, into any) error {
	var settings map[string]json.RawMessage
	if err := json.Unmarshal(raw, &settings); err != nil {
		return fmt.Errorf("the config of the step: %w", err)
	}
	for _, name := range hostSettings {
		delete(settings, name)
	}
	rest, err := json.Marshal(settings)
	if err != nil {
		return err
	}
	dec := json.NewDecoder(bytes.NewReader(rest))
	dec.DisallowUnknownFields()
	if err := dec.Decode(into); err != nil {
		return fmt.Errorf("the config of the step: %s", strings.TrimPrefix(err.Error(), "json: "))
	}
	return nil
}

func restore(state json.RawMessage, into any) error {
	if len(state) == 0 {
		return nil
	}
	if err := json.Unmarshal(state, into); err != nil {
		return fmt.Errorf("the state of the last look: %w", err)
	}
	return nil
}

// Problem is what is wrong with the config of a node before it runs, or nil.
func Problem(nodeType string, config json.RawMessage) error {
	switch nodeType {
	case SQLType:
		var c sqlConfig
		if err := decode(config, &c); err != nil {
			return err
		}
		return c.problem()
	case JarType:
		var c jarConfig
		if err := decode(config, &c); err != nil {
			return err
		}
		return c.problem()
	}
	return nil
}
