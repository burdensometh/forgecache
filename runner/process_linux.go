package runner

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"
)

func (p LinuxProcess) Run(ctx context.Context, spec ProcessSpec) (result ProcessResult) {
	start := time.Now()
	stdout, stderr := newPrefixLog(), newPrefixLog()
	defer func() {
		result.DurationNS = time.Since(start).Nanoseconds()
		result.Stdout, result.Stderr = stdout.result(), stderr.result()
	}()
	if err := ctx.Err(); err != nil {
		result.State, result.Detail = stateFromContext(err), err.Error()
		return result
	}
	if len(spec.Command) == 0 || !filepath.IsAbs(spec.Command[0]) {
		result.State, result.Detail = StartFailed, "executable must be absolute"
		return result
	}
	cmd := exec.Command(spec.Command[0], spec.Command[1:]...)
	cmd.Dir = spec.Directory
	cmd.Env = append([]string{}, spec.Env...)
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	drain := p.DrainTimeout
	if drain <= 0 {
		drain = 2 * time.Second
	}
	cmd.WaitDelay = drain
	if err := cmd.Start(); err != nil {
		result.State, result.Detail = StartFailed, err.Error()
		return result
	}
	result.Started = true
	exited := make(chan error, 1)
	go func() { exited <- cmd.Wait() }()
	var waitErr, killErr error
	select {
	case waitErr = <-exited:
		killErr = killGroup(cmd.Process.Pid)
	case <-ctx.Done():
		killErr = killGroup(cmd.Process.Pid)
		if killErr != nil {
			_ = cmd.Process.Kill()
		}
		waitErr = <-exited
	}
	cleanErr := errors.Join(killErr, waitGroup(cmd.Process.Pid, drain))
	if cmd.ProcessState != nil {
		status, ok := cmd.ProcessState.Sys().(syscall.WaitStatus)
		if ok && status.Signaled() {
			result.Signal = status.Signal().String()
		}
		if ok && status.Exited() {
			code := status.ExitStatus()
			result.ExitCode = &code
		}
	}
	switch {
	case cleanErr != nil:
		result.State, result.Detail = WaitFailed, cleanErr.Error()
	case ctx.Err() != nil:
		result.State, result.Detail = stateFromContext(ctx.Err()), ctx.Err().Error()
	case result.Signal != "":
		result.State = Signaled
	default:
		var exitErr *exec.ExitError
		if waitErr == nil || errors.As(waitErr, &exitErr) {
			result.State = Exited
		} else {
			result.State, result.Detail = WaitFailed, waitErr.Error()
		}
	}
	return result
}

func stateFromContext(err error) ProcessState {
	if errors.Is(err, context.DeadlineExceeded) {
		return TimedOut
	}
	return Canceled
}

func killGroup(id int) error {
	err := syscall.Kill(-id, syscall.SIGKILL)
	if errors.Is(err, syscall.ESRCH) {
		return nil
	}
	return err
}

func waitGroup(id int, timeout time.Duration) error {
	if err := syscall.Kill(-id, 0); errors.Is(err, syscall.ESRCH) {
		return nil
	}
	until := time.Now().Add(timeout)
	for {
		active, err := liveGroupMember(id)
		if err != nil || !active {
			return err
		}
		if !time.Now().Before(until) {
			return errors.New("process group did not settle")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// A container's pid 1 may leave dead descendants as zombies. Zombies no
// longer hold file descriptors and must not look like running writers.
func liveGroupMember(id int) (bool, error) {
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return false, err
	}
	group := strconv.Itoa(id)
	for _, entry := range entries {
		if _, err := strconv.Atoi(entry.Name()); err != nil {
			continue
		}
		data, err := os.ReadFile(filepath.Join("/proc", entry.Name(), "stat"))
		if errors.Is(err, os.ErrNotExist) || errors.Is(err, os.ErrPermission) || errors.Is(err, syscall.ESRCH) {
			continue
		}
		if err != nil {
			return false, err
		}
		line := string(data)
		end := strings.LastIndexByte(line, ')')
		if end < 0 {
			continue
		}
		fields := strings.Fields(line[end+1:])
		if len(fields) >= 3 && fields[2] == group && fields[0] != "Z" && fields[0] != "X" {
			return true, nil
		}
	}
	return false, nil
}
