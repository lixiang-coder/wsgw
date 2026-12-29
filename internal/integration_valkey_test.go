package wsgw_test

import (
	"context"
	"fmt"
	"os"
	"os/exec"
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

func startRealValkey() valkeyServer {
	dir, err := os.MkdirTemp("", "wsgw-valkey-")
	if err != nil {
		panic(err)
	}
	port := freePort()
	process := exec.Command(valkeyServerExecutable, "--bind", "127.0.0.1", "--port", fmt.Sprint(port), "--save", "", "--appendonly", "no", "--dir", dir)
	if err := process.Start(); err != nil {
		panic(fmt.Sprintf("%s start: %v", valkeyServerExecutable, err))
	}
	v := &realValkey{process: process, addr: fmt.Sprintf("127.0.0.1:%d", port), dir: dir}
	deadline := time.Now().Add(10 * time.Second)
	for {
		v.client, err = valkey.NewClient(valkey.ClientOption{InitAddress: []string{v.addr}, DisableCache: true, ForceSingleClient: true})
		if err == nil {
			return v
		}
		if time.Now().After(deadline) {
			_ = process.Process.Kill()
			panic(fmt.Sprintf("%s isn't available: %v", valkeyServerExecutable, err))
		}
		time.Sleep(20 * time.Millisecond)
	}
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
	_ = v.process.Wait()
	v.client.Close()
	_ = os.RemoveAll(v.dir)
}
