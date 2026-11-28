package runner

import (
	"context"
	"fmt"
	"time"

	"forgecache/cache"
)

type ProcessSpec struct {
	Command   []string
	Directory string
	Env       []string
}

type ProcessState string

const (
	Exited      ProcessState = "exited"
	StartFailed ProcessState = "start-failed"
	Signaled    ProcessState = "signaled"
	Canceled    ProcessState = "canceled"
	TimedOut    ProcessState = "timed-out"
	WaitFailed  ProcessState = "wait-failed"
)

type ProcessResult struct {
	Started    bool              `json:"started"`
	State      ProcessState      `json:"state"`
	ExitCode   *int              `json:"exit_code,omitempty"`
	Signal     string            `json:"signal,omitempty"`
	DurationNS int64             `json:"duration_ns"`
	Stdout     cache.CapturedLog `json:"stdout"`
	Stderr     cache.CapturedLog `json:"stderr"`
	Detail     string            `json:"detail,omitempty"`
}

func (r ProcessResult) Successful() bool {
	return r.Started && r.State == Exited && r.ExitCode != nil && *r.ExitCode == 0
}

func (r ProcessResult) Error() string {
	if r.Detail != "" {
		return fmt.Sprintf("%s: %s", r.State, r.Detail)
	}
	if r.ExitCode != nil {
		return fmt.Sprintf("%s with code %d", r.State, *r.ExitCode)
	}
	if r.Signal != "" {
		return fmt.Sprintf("%s: %s", r.State, r.Signal)
	}
	return string(r.State)
}

// Process implementations return only after the action's process group has
// stopped making changes to its working directory.
type Process interface {
	Run(context.Context, ProcessSpec) ProcessResult
}

type prefixLog struct {
	bytes     []byte
	truncated bool
}

func newPrefixLog() prefixLog {
	return prefixLog{bytes: []byte{}}
}

func (p *prefixLog) Write(data []byte) (int, error) {
	count := len(data)
	remaining := cache.MaxLogBytes - len(p.bytes)
	if count > remaining {
		p.truncated = true
		data = data[:remaining]
	}
	p.bytes = append(p.bytes, data...)
	return count, nil
}

func (p *prefixLog) result() cache.CapturedLog {
	return cache.CapturedLog{Bytes: p.bytes, Truncated: p.truncated}
}

type LinuxProcess struct {
	DrainTimeout time.Duration
}
