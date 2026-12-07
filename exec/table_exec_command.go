package exec

import (
	"context"

	"github.com/turbot/steampipe-plugin-sdk/v6/grpc/proto"
	"github.com/turbot/steampipe-plugin-sdk/v6/plugin"
	"github.com/turbot/steampipe-plugin-sdk/v6/plugin/transform"
)

func tableExecCommand(ctx context.Context) *plugin.Table {
	return &plugin.Table{
		Name:        "exec_command",
		Description: "Execute a command locally or on a remote machine and return the output as a single row.",
		List: &plugin.ListConfig{
			Hydrate: listExecCommand,
			KeyColumns: []*plugin.KeyColumn{
				{Name: "command", Require: plugin.Required},
			},
		},
		Columns: []*plugin.Column{
			// Top columns
			{Name: "stdout_output", Type: proto.ColumnType_STRING, Description: "Standard output from the command."},
			{Name: "stderr_output", Type: proto.ColumnType_STRING, Description: "Standard error output from the command."},
			{Name: "exit_code", Type: proto.ColumnType_INT, Description: "Exit code of the command."},
			{Name: "command", Type: proto.ColumnType_STRING, Transform: transform.FromQual("command"), Description: "Command to be run."},
		},
	}
}

func listExecCommand(ctx context.Context, d *plugin.QueryData, h *plugin.HydrateData) (interface{}, error) {
	command := d.EqualsQualString("command")
	if command == "" {
		// Empty command returns zero rows, on both the local and remote paths.
		return nil, nil
	}

	comm, isLocalConnection, err := GetCommunicator(d.Connection)
	if err != nil {
		plugin.Logger(ctx).Error("listExecCommand", "configuration_error", err)
		return nil, err
	}

	var out *commandOutput
	if isLocalConnection {
		out, err = runLocalCommand(ctx, d, h)
	} else {
		out, err = runRemoteCommand(ctx, comm, command)
	}
	if err != nil {
		plugin.Logger(ctx).Error("listExecCommand", "execution_error", err)
		return nil, err
	}
	if out == nil || out.Cancelled {
		// Empty command (zero rows), or the query was cancelled/timed out.
		return nil, nil
	}

	d.StreamListItem(ctx, out.asResult())
	return nil, nil
}
