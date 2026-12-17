//go:build unix

package main

import (
	"bytes"
	"io"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

// Regression: a command ended by a signal made reverb exit 1 instead of 128 plus the signal, as
// a shell would report it.
func TestSignalExitCode(t *testing.T) {
	var out, errOut bytes.Buffer
	t.Setenv("CI", "")
	if code := Main([]string{"run", "-dir", t.TempDir(), "--", "sh", "-c", "kill -TERM $$"}, &out, &errOut); code != 128+15 {
		t.Fatalf("exit %d", code)
	}
}

// lineWriter hands each write to a channel, so a test can wait for output.
type lineWriter struct {
	mu    sync.Mutex
	buf   bytes.Buffer
	lines chan string
}

func (w *lineWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.buf.Write(p)
	select {
	case w.lines <- string(p):
	default:
	}
	return len(p), nil
}

func TestServeUntilInterrupted(t *testing.T) {
	up, calls := upstream(t)
	dir := filepath.Join(t.TempDir(), "rec")
	t.Setenv("CI", "")
	t.Setenv("REVERB_MODE", "")
	stdout := &lineWriter{lines: make(chan string, 1)}
	var stderr bytes.Buffer
	done := make(chan int)
	go func() {
		done <- Main([]string{"serve", "-dir", dir, "-upstream", up.URL, "-listen", "127.0.0.1:0"}, stdout, &stderr)
	}()

	var banner string
	select {
	case banner = <-stdout.lines:
	case <-time.After(5 * time.Second):
		t.Fatal("serve did not start")
	}
	fields := strings.Fields(banner)
	if len(fields) < 5 || !strings.HasPrefix(fields[4], "http://") || !strings.Contains(banner, "forwarding to "+up.URL) {
		t.Fatalf("banner: %q", banner)
	}
	base := strings.TrimSuffix(fields[4], ",")
	resp, err := http.Post(base+"/chat/completions", "application/json", strings.NewReader(`{"q":1}`))
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || calls.Load() != 1 {
		t.Fatalf("status %d, calls %d", resp.StatusCode, calls.Load())
	}

	if err := syscall.Kill(syscall.Getpid(), syscall.SIGINT); err != nil {
		t.Fatal(err)
	}
	select {
	case code := <-done:
		if code != 0 || !strings.Contains(stderr.String(), "0 replayed, 1 recorded, 1 forwarded, 0 missed") {
			t.Fatalf("exit %d\n%s", code, stderr.String())
		}
	case <-time.After(10 * time.Second):
		t.Fatal("serve did not stop on SIGINT")
	}
	var out, errOut bytes.Buffer
	Main([]string{"prune", "-dir", dir, "-dry-run"}, &out, &errOut)
	if !strings.Contains(out.String(), "Would delete 0 of 1 recordings.") {
		t.Fatalf("serve did not write the used list: %s %s", out.String(), errOut.String())
	}
}

func TestServeErrors(t *testing.T) {
	var out, errOut bytes.Buffer
	if code := Main([]string{"serve", "-mode", "nope"}, &out, &errOut); code != 2 {
		t.Errorf("bad mode: %d", code)
	}
	if code := Main([]string{"serve", "-dir", t.TempDir(), "-listen", "256.0.0.1:1"}, &out, &errOut); code != 1 {
		t.Errorf("bad listen address: %d", code)
	}
	if code := Main([]string{"serve", "-bogus"}, &out, &errOut); code != 2 {
		t.Errorf("bad flag: %d", code)
	}
}

func TestCIDefaultsToReplay(t *testing.T) {
	t.Setenv("CI", "true")
	t.Setenv("REVERB_MODE", "")
	t.Setenv("OPENAI_API_KEY", "")
	t.Setenv("OPENAI_BASE_URL", "http://example.invalid")
	var out, errOut bytes.Buffer
	code := Main([]string{"run", "-dir", t.TempDir(), "--", "sh", "-c", `echo "$REVERB_MODE $OPENAI_API_KEY $OPENAI_BASE_URL"`}, &out, &errOut)
	if code != 0 || !strings.HasPrefix(out.String(), "replay reverb-replay http://127.0.0.1:") {
		t.Fatalf("exit %d: %q %s", code, out.String(), errOut.String())
	}
}

// Regression: in replay mode the stand-in key was added after the -env values, so it replaced
// a key set with -env.
func TestReplayKeepsAKeyGivenWithEnv(t *testing.T) {
	t.Setenv("CI", "")
	t.Setenv("REVERB_MODE", "")
	t.Setenv("OPENAI_API_KEY", "")
	var out, errOut bytes.Buffer
	code := Main([]string{"run", "-mode", "replay", "-dir", t.TempDir(), "-env", "OPENAI_API_KEY=sk-test", "--",
		"sh", "-c", `echo "$OPENAI_API_KEY"`}, &out, &errOut)
	if code != 0 || out.String() != "sk-test\n" {
		t.Fatalf("exit %d: %q %s", code, out.String(), errOut.String())
	}
}
