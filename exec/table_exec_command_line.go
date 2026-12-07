package exec

import (
	"context"

	"github.com/turbot/steampipe-plugin-sdk/v6/grpc/proto"
	"github.com/turbot/steampipe-plugin-sdk/v6/plugin"
	"github.com/turbot/steampipe-plugin-sdk/v6/plugin/transform"
)

func tableExecCommandLine(ctx context.Context) *plugin.Table {
	return &plugin.Table{
		Name:        "exec_command_line",
		Description: "Execute a command locally or on a remote machine and return one row per output line.",
		List: &plugin.ListConfig{
			Hydrate: listExecCommandLine,
			KeyColumns: []*plugin.KeyColumn{
				{Name: "command", Require: plugin.Required},
			},
		},
		Columns: []*plugin.Column{
			// Top columns
			{Name: "line", Type: proto.ColumnType_STRING, Description: "Line data."},
			{Name: "stream", Type: proto.ColumnType_STRING, Description: "Stream the line was sent to, e.g. stdout or stderr."},
			{Name: "line_number", Type: proto.ColumnType_INT, Description: "Line number within the stream."},
			{Name: "command", Type: proto.ColumnType_STRING, Transform: transform.FromQual("command"), Description: "Command to be run."},
		},
	}
}

func listExecCommandLine(ctx context.Context, d *plugin.QueryData, h *plugin.HydrateData) (interface{}, error) {
	command := d.EqualsQualString("command")
	if command == "" {
		// Empty command returns zero rows, on both the local and remote paths.
		return nil, nil
	}

	comm, isLocalConnection, err := GetCommunicator(d.Connection)
	if err != nil {
		plugin.Logger(ctx).Error("listExecCommandLine", "configuration_error", err)
		return nil, err
	}

	var out *commandOutput
	if isLocalConnection {
		out, err = runLocalCommand(ctx, d, h)
	} else {
		out, err = runRemoteCommand(ctx, comm, command)
	}
	if err != nil {
		plugin.Logger(ctx).Error("listExecCommandLine", "execution_error", err)
		return nil, err
	}
	if out == nil || out.Cancelled {
		// Empty command (zero rows), or the query was cancelled/timed out.
		return nil, nil
	}

	// Each line is emitted exactly once, tagged with the stream that produced
	// it, and numbered from 1 within that stream.
	for _, row := range out.asRows() {
		d.StreamListItem(ctx, row)
	}
	return nil, nil
}
