package flink

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/Tnsor-Labs/brokoli-plugin-go/action"
	"github.com/Tnsor-Labs/brokoli-plugin-go/config"
)

// common is what both node types have in their config.
type common struct {
	ConnID string                 `json:"conn_id"`
	Name   string                 `json:"name"`
	Conf   map[string]config.Text `json:"conf"`
	Until  string                 `json:"until"`
}

func (c *common) problem() error {
	if c.ConnID == "" {
		return fmt.Errorf("conn_id is missing: a saved connection to the Flink cluster")
	}
	if !config.OneOf(c.Until, "", "finished", "running") {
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

// Open tells the two node types apart by what they cannot do without, because
// a request does not name its type.
func Open(req *action.Request, state json.RawMessage) (action.Step, error) {
	var has struct{ SQL, Jar *json.RawMessage }
	if err := json.Unmarshal(req.Config, &has); err != nil {
		return nil, fmt.Errorf("the config of the step: %w", err)
	}
	switch {
	case has.SQL != nil:
		return openSQL(req, state)
	case has.Jar != nil:
		return openJar(req, state)
	}
	return nil, errors.New("the config has neither sql, for a Flink SQL step, nor jar, for a Flink job")
}

// Problem is what is wrong with the config of a node before it runs, or nil.
func Problem(nodeType string, raw json.RawMessage) error {
	switch nodeType {
	case SQLType:
		var c sqlConfig
		if err := config.Decode(raw, &c); err != nil {
			return err
		}
		return c.problem()
	case JarType:
		var c jarConfig
		if err := config.Decode(raw, &c); err != nil {
			return err
		}
		return c.problem()
	}
	return nil
}
