package runner

import (
	"context"
	"fmt"
	"sort"

	"forgecache/retention"
	"forgecache/spec"
)

type outcome struct {
	receipt  ActionReceipt
	artifact artifact
}

// schedule keeps graph mutation in one goroutine. Workers receive immutable
// snapshots and dependency artifacts and send exactly one terminal outcome.
// When a checkpoint is present, every terminal outcome is durably recorded as
// soon as it is known, and a failing record write stops the run.
func (e Engine) schedule(ctx context.Context, req Request, graph spec.Graph, snapshots map[string]snapshot, checkpoint *checkpointState, guard *retention.Guard) (map[string]outcome, error) {
	incoming := make(map[string]int, len(graph.Order))
	done := make(map[string]outcome, len(graph.Order))
	var ready []string
	for _, id := range graph.Order {
		incoming[id] = len(graph.Actions[id].DependsOn)
		if incoming[id] == 0 {
			ready = append(ready, id)
		}
	}
	sort.Strings(ready)
	completed := make(chan outcome, req.Jobs)
	running := 0
	finish := func(item outcome) {
		id := item.receipt.ID
		done[id] = item
		for _, next := range graph.Dependents[id] {
			incoming[next]--
			if incoming[next] == 0 {
				ready = append(ready, next)
			}
		}
	}
	var recordErr error
	var settleErr func(error)
	settleErr = func(err error) {
		recordErr = err
		for _, id := range graph.Order {
			if _, ok := done[id]; ok {
				continue
			}
			finish(outcome{receipt: ActionReceipt{
				ID: id, Status: StatusCanceled, Stage: "checkpoint", Error: err.Error(),
			}})
		}
	}
	for len(done) < len(graph.Order) && recordErr == nil {
		for len(ready) > 0 && running < req.Jobs && recordErr == nil {
			id := ready[0]
			ready = ready[1:]
			action := graph.Actions[id]
			deps, blocked := dependencies(action, done)
			var item outcome
			switch {
			case ctx.Err() != nil:
				item = outcome{receipt: ActionReceipt{
					ID: id, Status: StatusCanceled, Stage: "schedule", Error: ctx.Err().Error(),
				}}
			case len(blocked) > 0:
				item = outcome{receipt: ActionReceipt{
					ID: id, Status: StatusBlocked, Stage: "schedule",
					BlockedBy: blocked, Error: "dependency did not complete successfully",
				}}
			default:
				if checkpoint != nil {
					if reused, ok := checkpoint.reuseFor(action, done); ok {
						finish(reused)
						if err := checkpoint.advance(ctx, reused); err != nil {
							settleErr(err)
						}
						continue
					}
				}
				running++
				go func() {
					completed <- e.action(ctx, action, req.Plan.Toolchain, snapshots[action.Input], deps, guard)
				}()
				continue
			}
			finish(item)
			if checkpoint != nil {
				if err := checkpoint.advance(ctx, item); err != nil {
					settleErr(err)
				}
			}
		}
		if running > 0 && recordErr == nil {
			result := <-completed
			running--
			finish(result)
			if checkpoint != nil {
				if err := checkpoint.advance(ctx, result); err != nil {
					settleErr(err)
				}
			}
		}
	}
	// A progress-write failure stops scheduling but in-flight workers still
	// own scratch and store handles. Drain them before returning so the caller's
	// lease cleanup does not race a live action.
	for running > 0 {
		<-completed
		running--
	}
	return done, recordErr
}

func dependencies(action spec.ActionSpec, done map[string]outcome) (map[string]artifact, []string) {
	deps := make(map[string]artifact, len(action.DependsOn))
	var blocked []string
	for _, name := range action.DependsOn {
		result := done[name]
		if !succeeded(result.receipt.Status) {
			blocked = append(blocked, name)
		} else {
			deps[name] = result.artifact
		}
	}
	sort.Strings(blocked)
	return deps, blocked
}

func succeeded(status string) bool {
	return status == StatusExecuted || status == StatusHit
}

type stageError struct {
	name string
	err  error
}

func (e stageError) Error() string {
	return fmt.Sprintf("%s: %v", e.name, e.err)
}

func (e stageError) Unwrap() error { return e.err }
