// Persist the accepted plan and each irreversible runtime intent before execution.

package worker

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"

	"github.com/WarriorIcon/go-orchestration-engine/internal/cluster"
)

type record struct {
	RuntimeID   string
	Pending     string
	Stopped     int64
	UnusedGrant bool
}

type journal struct {
	Node    string
	Version int64
	Desired map[string]cluster.Assignment
	Records map[string]record
}

// New takes the local execution lock until Close, even across a change of session.
func New(dir string, runtime Runtime) (*Agent, error) {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	lock, err := os.OpenFile(filepath.Join(dir, "agent.lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	a := &Agent{lock: lock, dir: dir, runtime: runtime, samples: make(map[string]sample), wake: make(chan struct{}, 1)}
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = lock.Close()
		return nil, fmt.Errorf("worker lock: %w", err)
	}
	if err := a.load(); err != nil {
		_ = a.Close()
		return nil, err
	}
	return a, nil
}

// Close releases the execution lock after Run has returned.
func (a *Agent) Close() error { return a.lock.Close() }

func (a *Agent) load() error {
	path := filepath.Join(a.dir, "journal.json")
	b, err := os.ReadFile(path)
	switch {
	case errors.Is(err, os.ErrNotExist):
		// A lost journal might hide a create that the daemon is still processing.
		info, err := a.lock.Stat()
		if err != nil {
			return err
		}
		if info.Size() != 0 {
			return errors.New("worker journal missing, inspect pending operations")
		}
		a.state = journal{Desired: make(map[string]cluster.Assignment), Records: make(map[string]record)}
		if err := a.save(); err != nil {
			return err
		}
		if _, err := a.lock.WriteString("initialized\n"); err != nil {
			return err
		}
		return a.lock.Sync()
	case err != nil:
		return err
	}
	if json.Unmarshal(b, &a.state) != nil || a.state.Desired == nil || a.state.Records == nil {
		return errors.New("invalid worker journal")
	}
	return nil
}

// save runs under the agent lock. Any write error disables further execution.
func (a *Agent) save() (err error) {
	defer func() {
		if err != nil {
			a.fatal = err
		}
	}()
	f, err := os.CreateTemp(a.dir, ".journal-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	err = json.NewEncoder(f).Encode(a.state)
	if err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	if err := os.Rename(f.Name(), filepath.Join(a.dir, "journal.json")); err != nil {
		return err
	}
	dir, err := os.Open(a.dir)
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}
