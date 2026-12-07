package exec

import (
	"context"
	"os"
	"sync"
	"testing"

	"github.com/hashicorp/go-hclog"
	"github.com/turbot/steampipe-plugin-sdk/v6/grpc/proto"
	"github.com/turbot/steampipe-plugin-sdk/v6/plugin"
	"github.com/turbot/steampipe-plugin-sdk/v6/plugin/context_key"
)

// testExecutable returns the path of the current test binary.
func testExecutable() string {
	if path, err := os.Executable(); err == nil {
		return path
	}
	return os.Args[0]
}

// testContext returns a context carrying the logger the plugin expects, so the
// production code can be exercised directly.
func testContext(t *testing.T) context.Context {
	t.Helper()
	return context.WithValue(context.Background(), context_key.Logger, hclog.NewNullLogger())
}

// newTestConnection builds a plugin connection carrying the given exec config.
func newTestConnection(conf execConfig) *plugin.Connection {
	connection := &plugin.Connection{Name: "test"}
	connection.SetConfig(conf)
	return connection
}

// newTestQueryData builds QueryData for a single command qual. Rows streamed by
// the list functions are collected into the returned slice.
func newTestQueryData(command string, connection *plugin.Connection) (*plugin.QueryData, *rowCollector) {
	collector := &rowCollector{}
	d := &plugin.QueryData{
		Connection: connection,
		EqualsQuals: plugin.KeyColumnEqualsQualMap{
			"command": &proto.QualValue{
				Value: &proto.QualValue_StringValue{StringValue: command},
			},
		},
	}
	d.StreamListItem = collector.collect
	return d, collector
}

// rowCollector is a goroutine-safe sink for streamed rows.
type rowCollector struct {
	mu   sync.Mutex
	rows []interface{}
}

func (c *rowCollector) collect(_ context.Context, items ...interface{}) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.rows = append(c.rows, items...)
}

func (c *rowCollector) len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.rows)
}

func (c *rowCollector) snapshot() []interface{} {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]interface{}(nil), c.rows...)
}

// results returns the collected commandResult rows, failing if any collected
// item is of an unexpected type.
func (c *rowCollector) results(t *testing.T) []commandResult {
	t.Helper()
	var results []commandResult
	for _, item := range c.snapshot() {
		result, ok := item.(commandResult)
		if !ok {
			t.Fatalf("unexpected streamed item type %T", item)
		}
		results = append(results, result)
	}
	return results
}

// outputRows returns the collected outputRow rows, failing if any collected
// item is of an unexpected type.
func (c *rowCollector) outputRows(t *testing.T) []outputRow {
	t.Helper()
	var rows []outputRow
	for _, item := range c.snapshot() {
		row, ok := item.(outputRow)
		if !ok {
			t.Fatalf("unexpected streamed item type %T", item)
		}
		rows = append(rows, row)
	}
	return rows
}

// helperInterpreter returns the interpreter config that runs a helper test
// function in this test binary. The helper is selected by EXEC_HELPER_ROLE from
// the environment, so no shell quoting is involved and behaviour is identical
// on every platform. The environment is inherited from the test process.
func helperInterpreter(helperName string) []string {
	return []string{testExecutable(), "-test.run=^" + helperName + "$"}
}
