package durable

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/googleadk"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
)

// A job that is running when alwayson is upgraded continues on the new code only
// if that code replays its history. A failure here means a workflow change needs
// workflow.GetVersion around it.
func TestRunningJobsSurviveAnUpgrade(t *testing.T) {
	plugin, err := googleadk.NewPlugin(googleadk.Config{})
	require.NoError(t, err)
	r, err := worker.NewWorkflowReplayerWithOptions(worker.WorkflowReplayerOptions{Plugins: []worker.Plugin{plugin}})
	require.NoError(t, err)
	r.RegisterWorkflow(RCAWorkflow)
	r.RegisterWorkflow(ReflectionWorkflow)
	r.RegisterWorkflow(ReasoningWorkflow)
	r.RegisterWorkflow(WatchWorkflow)
	host := &spotHost{servers: []string{"k8s"}}
	r.RegisterWorkflowWithOptions(host.Run, workflow.RegisterOptions{Name: SpotWorkflowName})

	files, err := filepath.Glob("testdata/histories/*.json")
	require.NoError(t, err)
	require.NotEmpty(t, files)
	for _, f := range files {
		t.Run(filepath.Base(f), func(t *testing.T) {
			raw, err := os.Open(f)
			require.NoError(t, err)
			defer raw.Close()
			h, err := client.HistoryFromJSON(raw, client.HistoryJSONOptions{})
			require.NoError(t, err)
			// A workflow names its children after its own id.
			id := h.Events[0].GetWorkflowExecutionStartedEventAttributes().GetWorkflowId()
			require.NoError(t, r.ReplayWorkflowHistoryWithOptions(nil, h, worker.ReplayWorkflowHistoryOptions{
				OriginalExecution: workflow.Execution{ID: id},
			}))
		})
	}
}
