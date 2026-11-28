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
func (e Engine) schedule(ctx context.Context, req Request, graph spec.Graph, snapshots map[snapshotKey]snapshot, guard *retention.Guard) map[string]outcome {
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
	for len(done) < len(graph.Order) {
		for len(ready) > 0 && running < req.Jobs {
			id := ready[0]
			ready = ready[1:]
			action := graph.Actions[id]
			deps, blocked := dependencies(action, done)
			switch {
			case ctx.Err() != nil:
				finish(outcome{receipt: ActionReceipt{
					ID: id, Status: StatusCanceled, Stage: "schedule", Error: ctx.Err().Error(),
				}})
			case len(blocked) > 0:
				finish(outcome{receipt: ActionReceipt{
					ID: id, Status: StatusBlocked, Stage: "schedule",
					BlockedBy: blocked, Error: "dependency did not complete successfully",
				}})
			default:
				running++
				snap := snapshots[snapshotKey{name: action.Input, executable: action.InputExec}]
				go func() {
					completed <- e.action(ctx, action, req.Plan.Toolchain, snap, deps, guard)
				}()
			}
		}
		if running > 0 {
			result := <-completed
			running--
			finish(result)
		}
	}
	return done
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
