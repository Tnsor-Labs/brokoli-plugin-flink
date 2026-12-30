// brokoli-plugin-flink runs SQL scripts and jars on an Apache Flink cluster as
// steps of a Brokoli pipeline.
package main

import (
	"github.com/Tnsor-Labs/brokoli-plugin-flink/internal/flink"
	"github.com/Tnsor-Labs/brokoli-plugin-go/action"
)

func main() {
	action.Plugin{
		Name: "flink", Version: "0.1.1", Description: "Run SQL and jars on an Apache Flink cluster",
		Types: []action.Type{
			{Type: flink.SQLType, DisplayName: "Flink SQL", Description: "Run a SQL script on the SQL Gateway and wait for its jobs"},
			{Type: flink.JarType, DisplayName: "Flink job", Description: "Run an uploaded jar and wait for its job"},
		},
		Open: flink.Open, Problem: flink.Problem,
	}.Main()
}
