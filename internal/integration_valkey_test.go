package wsgw_test

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/valkey-io/valkey-go"
)

// valkeyServer is the Valkey of a test cluster: miniredis or a real one.
type valkeyServer interface {
	Addr() string
	Exists(key string) bool
	Get(key string) (string, error)
	// FlushAll makes the server lose its data.
	FlushAll()
	// Suspend makes the server unavailable until Resume. It keeps its data.
	Suspend()
	Resume()
	Close()
}

// miniredisServer is miniredis with a clock: by itself, it never lets a key expire. When it is suspended, it refuses
// connections.
type miniredisServer struct {
	*miniredis.Miniredis
	stopClock    context.CancelFunc
	clockStopped sync.WaitGroup
}

func startMiniredis() valkeyServer {
	server, err := miniredis.Run()
	if err != nil {
		panic(fmt.Sprintf("miniredis start: %v", err))
	}
	ctx, stopClock := context.WithCancel(context.Background())
	m := &miniredisServer{Miniredis: server, stopClock: stopClock}
	m.clockStopped.Go(func() {
		ticker := time.NewTicker(20 * time.Millisecond)
		defer ticker.Stop()
		last := time.Now()
		for {
			select {
			case <-ctx.Done():
				return
			case now := <-ticker.C:
				// This is what makes the keys expire: miniredis' own time stands still.
				server.FastForward(now.Sub(last))
				last = now
			}
		}
	})
	return m
}

func (m *miniredisServer) Suspend() { m.Miniredis.Close() }

func (m *miniredisServer) Resume() {
	if err := m.Restart(); err != nil {
		panic(fmt.Sprintf("miniredis restart: %v", err))
	}
}

func (m *miniredisServer) Close() {
	m.stopClock()
	m.clockStopped.Wait()
	m.Miniredis.Close()
}

const valkeyServerExecutable = "valkey-server"

// realValkey is a process of valkey-server. When it is suspended, it accepts connections, but doesn't answer. Once
// resumed, it executes the commands that it got in the meantime.
type realValkey struct {
	process *exec.Cmd
	exited  chan struct{} // closed when the process has ended
	addr    string
	client  valkey.Client
	dir     string
}

// requireValkeyServer skips the test if there is no valkey-server to run it on.
func requireValkeyServer(t *testing.T) {
	if _, err := exec.LookPath(valkeyServerExecutable); err != nil {
		t.Skipf("%s isn't installed: %v", valkeyServerExecutable, err)
	}
}

// startRealValkey starts a valkey-server on a free port. Another program can take the port before the server does, so it
// may need more than one attempt.
func startRealValkey() valkeyServer {
	const attempts = 5
	var err error
	for range attempts {
		var v *realValkey
		if v, err = tryStartRealValkey(freePort()); err == nil {
			return v
		}
	}
	panic(fmt.Sprintf("%s start: %v", valkeyServerExecutable, err))
}

// tryStartRealValkey returns an error if the server doesn't get the port, or doesn't become available.
func tryStartRealValkey(port int) (*realValkey, error) {
	dir, err := os.MkdirTemp("", "wsgw-valkey-")
	if err != nil {
		return nil, err
	}
	process := exec.Command(valkeyServerExecutable, "--bind", "127.0.0.1", "--port", fmt.Sprint(port), "--save", "", "--appendonly", "no", "--dir", dir)
	if err := process.Start(); err != nil {
		_ = os.RemoveAll(dir)
		return nil, err
	}
	v := &realValkey{process: process, exited: make(chan struct{}), addr: fmt.Sprintf("127.0.0.1:%d", port), dir: dir}
	go func() {
		_ = process.Wait()
		close(v.exited)
	}()
	if err := v.connect(); err != nil {
		v.Close()
		return nil, err
	}
	return v, nil
}

// connect waits until the server is available. It returns an error if the server has exited, or if it is another one that
// answers at the address: the tests must not touch the data of a server that isn't theirs.
func (v *realValkey) connect() error {
	deadline := time.After(10 * time.Second)
	for {
		client, err := valkey.NewClient(valkey.ClientOption{InitAddress: []string{v.addr}, DisableCache: true, ForceSingleClient: true})
		if err == nil {
			v.client = client
			return v.requireOwnProcess()
		}
		select {
		case <-v.exited:
			return fmt.Errorf("the server at %s has exited: %s", v.addr, v.process.ProcessState)
		case <-deadline:
			return fmt.Errorf("the server at %s isn't available: %w", v.addr, err)
		case <-time.After(20 * time.Millisecond):
		}
	}
}

// requireOwnProcess returns an error if the server that the client is connected to isn't the process that we started.
func (v *realValkey) requireOwnProcess() error {
	info, err := v.client.Do(context.Background(), v.client.B().Info().Section("server").Build()).ToString()
	if err != nil {
		return err
	}
	if !strings.Contains(info, fmt.Sprintf("\nprocess_id:%d\r\n", v.process.Process.Pid)) {
		return fmt.Errorf("another server answers at %s", v.addr)
	}
	return nil
}

func (v *realValkey) Addr() string { return v.addr }

func (v *realValkey) Exists(key string) bool {
	count, err := v.client.Do(context.Background(), v.client.B().Exists().Key(key).Build()).AsInt64()
	if err != nil {
		panic(err)
	}
	return count == 1
}

func (v *realValkey) Get(key string) (string, error) {
	return v.client.Do(context.Background(), v.client.B().Get().Key(key).Build()).ToString()
}

func (v *realValkey) FlushAll() {
	if err := v.client.Do(context.Background(), v.client.B().Flushall().Build()).Error(); err != nil {
		panic(err)
	}
}

func (v *realValkey) Suspend() { v.signal(syscall.SIGSTOP) }

func (v *realValkey) Resume() { v.signal(syscall.SIGCONT) }

func (v *realValkey) signal(signal syscall.Signal) {
	if err := v.process.Process.Signal(signal); err != nil {
		panic(err)
	}
}

func (v *realValkey) Close() {
	_ = v.process.Process.Kill()
	<-v.exited
	if v.client != nil {
		v.client.Close()
	}
	_ = os.RemoveAll(v.dir)
}
