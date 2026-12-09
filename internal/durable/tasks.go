package durable

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	axv1 "github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"gopkg.in/yaml.v3"
)

const atespace = "default"

// Tasks is the lifecycle of AX Tasks, which spots are.
type Tasks interface {
	// State is the task's state, and whether there is such a task.
	State(ctx context.Context, name string) (axv1.TaskState, bool, error)
	Create(ctx context.Context, manifest []byte) error
	Resume(ctx context.Context, name string) error
	Suspend(ctx context.Context, name string) error
	Delete(ctx context.Context, name string) error
	// Busy counts the tasks whose name starts with prefix and that hold a worker.
	Busy(ctx context.Context, prefix string) (int, error)
	// Finished names the suspended tasks starting with prefix, oldest first.
	Finished(ctx context.Context, prefix string) ([]string, error)
}

// axTasks talks to ax-server's gRPC API. The server does not authenticate its
// callers; a NetworkPolicy keeps tasks away from it.
type axTasks struct{ c axv1.AXClient }

func newAXTasks(server string) (Tasks, error) {
	target := strings.TrimPrefix(server, "http://")
	if target == "" || strings.Contains(target, "://") {
		return nil, fmt.Errorf("--ax-server: want http://host:port, got %q", server)
	}
	conn, err := grpc.NewClient(target, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}
	return axTasks{axv1.NewAXClient(conn)}, nil
}

func (a axTasks) State(ctx context.Context, name string) (axv1.TaskState, bool, error) {
	t, err := a.c.GetTask(ctx, &axv1.GetTaskRequest{Atespace: atespace, Name: name})
	if status.Code(err) == codes.NotFound {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	return t.GetStatus().GetState(), true, nil
}

func (a axTasks) Create(ctx context.Context, manifest []byte) error {
	var t axv1.Task
	if err := yaml.Unmarshal(manifest, &t); err != nil {
		return &badTemplate{err}
	}
	_, err := a.c.CreateTask(ctx, &axv1.CreateTaskRequest{Task: &t})
	if status.Code(err) == codes.InvalidArgument {
		return &badTemplate{err}
	}
	return err
}

func (a axTasks) Resume(ctx context.Context, name string) error {
	_, err := a.c.ResumeTask(ctx, &axv1.ResumeTaskRequest{Atespace: atespace, Name: name})
	if err != nil {
		if s, found, serr := a.State(ctx, name); serr == nil && found && s == axv1.TaskState_TASK_STATE_RUNNING {
			return nil
		}
	}
	return err
}

func (a axTasks) Suspend(ctx context.Context, name string) error {
	_, err := a.c.SuspendTask(ctx, &axv1.SuspendTaskRequest{Atespace: atespace, Name: name})
	if err != nil {
		if s, found, serr := a.State(ctx, name); serr == nil && found && s == axv1.TaskState_TASK_STATE_SUSPENDED {
			return nil
		}
	}
	return err
}

func (a axTasks) Delete(ctx context.Context, name string) error {
	_, err := a.c.DeleteTask(ctx, &axv1.DeleteTaskRequest{Atespace: atespace, Name: name})
	if status.Code(err) == codes.NotFound {
		return nil
	}
	return err
}

func (a axTasks) Busy(ctx context.Context, prefix string) (int, error) {
	n, page := 0, ""
	for {
		res, err := a.c.ListTasks(ctx, &axv1.ListTasksRequest{Atespace: atespace, PageSize: 200, PageToken: page})
		if err != nil {
			return 0, err
		}
		for _, t := range res.GetTasks() {
			switch t.GetStatus().GetState() {
			case axv1.TaskState_TASK_STATE_SUSPENDED, axv1.TaskState_TASK_STATE_CRASHED, axv1.TaskState_TASK_STATE_DELETING:
			default:
				if strings.HasPrefix(t.GetMetadata().GetName(), prefix) {
					n++
				}
			}
		}
		if page = res.GetNextPageToken(); page == "" {
			return n, nil
		}
	}
}

func (a axTasks) Finished(ctx context.Context, prefix string) ([]string, error) {
	var found []*axv1.Task
	page := ""
	for {
		res, err := a.c.ListTasks(ctx, &axv1.ListTasksRequest{Atespace: atespace, PageSize: 200, PageToken: page})
		if err != nil {
			return nil, err
		}
		for _, t := range res.GetTasks() {
			if t.GetStatus().GetState() == axv1.TaskState_TASK_STATE_SUSPENDED && strings.HasPrefix(t.GetMetadata().GetName(), prefix) {
				found = append(found, t)
			}
		}
		if page = res.GetNextPageToken(); page == "" {
			break
		}
	}
	slices.SortFunc(found, func(x, y *axv1.Task) int {
		return x.GetMetadata().GetCreateTime().AsTime().Compare(y.GetMetadata().GetCreateTime().AsTime())
	})
	names := make([]string, 0, len(found))
	for _, t := range found {
		names = append(names, t.GetMetadata().GetName())
	}
	return names, nil
}

// badTemplate is a manifest that no retry will make valid.
type badTemplate struct{ err error }

func (e *badTemplate) Error() string { return "agent task template: " + e.err.Error() }
func (e *badTemplate) Unwrap() error { return e.err }

func isBadTemplate(err error) bool {
	var b *badTemplate
	return errors.As(err, &b)
}
