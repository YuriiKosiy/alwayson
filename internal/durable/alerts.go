package durable

import (
	"context"
	"fmt"

	"github.com/rs/zerolog"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/interceptor"
)

// alertAttempt is the attempt whose failure is told: once for each activity,
// early enough to act and late enough to skip a single blip.
const alertAttempt = 3

// retryAlerts reports an activity that keeps failing, which Temporal otherwise
// retries without a word.
type retryAlerts struct {
	interceptor.WorkerInterceptorBase
	log  zerolog.Logger
	tell func(ctx context.Context, key, text string) // may be nil
}

func (r *retryAlerts) InterceptActivity(_ context.Context, next interceptor.ActivityInboundInterceptor) interceptor.ActivityInboundInterceptor {
	return &alertingActivity{ActivityInboundInterceptorBase: interceptor.ActivityInboundInterceptorBase{Next: next}, r: r}
}

type alertingActivity struct {
	interceptor.ActivityInboundInterceptorBase
	r *retryAlerts
}

func (a *alertingActivity) ExecuteActivity(ctx context.Context, in *interceptor.ExecuteActivityInput) (any, error) {
	out, err := a.Next.ExecuteActivity(ctx, in)
	if err == nil {
		return out, nil
	}
	info := activity.GetInfo(ctx)
	if info.Attempt != alertAttempt {
		return out, err
	}
	a.r.log.Warn().Err(err).Str("component", "durable").Str("activity", info.ActivityType.Name).
		Str("workflow", info.WorkflowExecution.ID).Int32("attempt", info.Attempt).Msg("activity keeps failing")
	if a.r.tell != nil {
		a.r.tell(ctx, info.WorkflowExecution.RunID+"-"+info.ActivityID+"-alert",
			fmt.Sprintf("%s in %s keeps failing (attempt %d): %s", info.ActivityType.Name, info.WorkflowExecution.ID, info.Attempt, truncate(err.Error(), 300)))
	}
	return out, err
}
