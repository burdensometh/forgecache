package spec

import (
	"container/heap"
	"fmt"
	"sort"

	"forgecache/internal/contract"
)

type Plan struct {
	Version   int          `json:"version"`
	Toolchain string       `json:"toolchain"`
	Actions   []ActionSpec `json:"actions"`
}

type Graph struct {
	Actions    map[string]ActionSpec
	Order      []string
	Dependents map[string][]string
}

func DecodePlan(data []byte) (Plan, error) {
	var plan Plan
	if err := contract.DecodeDocument(data, &plan); err != nil {
		return Plan{}, err
	}
	if _, err := plan.Graph(); err != nil {
		return Plan{}, err
	}
	return plan, nil
}

func (p Plan) Graph() (Graph, error) {
	if p.Version != contract.Version || p.Toolchain == "" || !validText(p.Toolchain, 128) {
		return Graph{}, fmt.Errorf("expected a v1 plan with a toolchain identifier")
	}
	if len(p.Actions) == 0 || len(p.Actions) > MaxActions {
		return Graph{}, fmt.Errorf("plan must have 1–%d actions", MaxActions)
	}
	graph := Graph{
		Actions:    make(map[string]ActionSpec, len(p.Actions)),
		Dependents: make(map[string][]string, len(p.Actions)),
		Order:      make([]string, 0, len(p.Actions)),
	}
	for _, action := range p.Actions {
		if err := action.Validate(); err != nil {
			return Graph{}, fmt.Errorf("action %q: %w", action.ID, err)
		}
		if _, exists := graph.Actions[action.ID]; exists {
			return Graph{}, fmt.Errorf("duplicate action %q", action.ID)
		}
		graph.Actions[action.ID] = action
	}
	incoming := make(map[string]int, len(p.Actions))
	ready := &identifierHeap{}
	for _, action := range p.Actions {
		incoming[action.ID] = len(action.DependsOn)
		if len(action.DependsOn) == 0 {
			heap.Push(ready, action.ID)
		}
		for _, dep := range action.DependsOn {
			if _, exists := graph.Actions[dep]; !exists {
				return Graph{}, fmt.Errorf("action %q references missing dependency %q", action.ID, dep)
			}
			graph.Dependents[dep] = append(graph.Dependents[dep], action.ID)
		}
	}
	for id := range graph.Dependents {
		sort.Strings(graph.Dependents[id])
	}
	for ready.Len() > 0 {
		id := heap.Pop(ready).(string)
		graph.Order = append(graph.Order, id)
		for _, next := range graph.Dependents[id] {
			incoming[next]--
			if incoming[next] == 0 {
				heap.Push(ready, next)
			}
		}
	}
	if len(graph.Order) != len(p.Actions) {
		var unresolved []string
		for id, remaining := range incoming {
			if remaining > 0 {
				unresolved = append(unresolved, id)
			}
		}
		sort.Strings(unresolved)
		return Graph{}, fmt.Errorf("dependency cycle leaves actions unresolved: %v", unresolved)
	}
	return graph, nil
}

type identifierHeap []string

func (s identifierHeap) Len() int           { return len(s) }
func (s identifierHeap) Less(i, j int) bool { return s[i] < s[j] }
func (s identifierHeap) Swap(i, j int)      { s[i], s[j] = s[j], s[i] }
func (s *identifierHeap) Push(value any)    { *s = append(*s, value.(string)) }
func (s *identifierHeap) Pop() any {
	last := len(*s) - 1
	value := (*s)[last]
	*s = (*s)[:last]
	return value
}
