package main

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
)

// TestHelperChild is not a real test: kaset run starts the test binary again with
// KASET_TEST_CHILD set, and it then plays the part of the program under test.
func TestHelperChild(t *testing.T) {
	if os.Getenv("KASET_TEST_CHILD") == "" {
		t.Skip("helper process")
	}
	base := os.Getenv("OPENAI_BASE_URL")
	for _, q := range strings.Split(os.Getenv("KASET_TEST_QUESTIONS"), ",") {
		req, _ := http.NewRequest("POST", base+"/chat/completions",
			strings.NewReader(fmt.Sprintf(`{"model":"m","messages":[{"role":"user","content":%q}]}`, q)))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+os.Getenv("OPENAI_API_KEY"))
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			fmt.Println("error:", err)
			os.Exit(3)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		fmt.Printf("%d %s\n", resp.StatusCode, body)
	}
	fmt.Println("key:", os.Getenv("OPENAI_API_KEY"), "mode:", os.Getenv("KASET_MODE"))
	os.Exit(0)
}

func upstream(t *testing.T) (*httptest.Server, *atomic.Int32) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		body, _ := io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"answer":"live","echo":%d}`, len(body))
	}))
	t.Cleanup(srv.Close)
	return srv, &calls
}

func runKaset(t *testing.T, questions string, args ...string) (int, string, string) {
	t.Helper()
	t.Setenv("KASET_TEST_CHILD", "1")
	t.Setenv("KASET_TEST_QUESTIONS", questions)
	t.Setenv("OPENAI_API_KEY", "")
	t.Setenv("CI", "")
	t.Setenv("KASET_MODE", "")
	var out, errOut bytes.Buffer
	full := append([]string{"run"}, args...)
	full = append(full, "--", os.Args[0], "-test.run=^TestHelperChild$")
	code := Main(full, &out, &errOut)
	return code, out.String(), errOut.String()
}

func TestRunRecordsThenReplaysOffline(t *testing.T) {
	up, calls := upstream(t)
	dir := filepath.Join(t.TempDir(), "rec")

	code, out, errOut := runKaset(t, "hi,bye", "-dir", dir, "-upstream", up.URL)
	if code != 0 || strings.Count(out, `200 {"answer":"live"`) != 2 || calls.Load() != 2 {
		t.Fatalf("auto run: %d\n%s\n%s", code, out, errOut)
	}
	if !strings.Contains(errOut, "auto mode: 0 replayed, 2 recorded, 2 forwarded, 0 missed") {
		t.Fatalf("summary:\n%s", errOut)
	}

	up.Close() // from here on the network is gone
	code, out, errOut = runKaset(t, "hi,bye", "-dir", dir, "-upstream", up.URL, "-mode", "replay", "-quiet")
	if code != 0 || strings.Count(out, `200 {"answer":"live"`) != 2 {
		t.Fatalf("replay run: %d\n%s\n%s", code, out, errOut)
	}
	if !strings.Contains(out, "key: kaset-replay mode: replay") {
		t.Fatalf("child env:\n%s", out)
	}
	if strings.Contains(errOut, "replay  POST") || strings.Contains(errOut, "replayed") {
		t.Fatalf("-quiet still logged routine lines:\n%s", errOut)
	}

	// A new question has no recording: the child sees a 404 and kaset fails the run.
	code, out, errOut = runKaset(t, "hi,new question", "-dir", dir, "-upstream", up.URL, "-mode", "replay")
	if code != 1 || !strings.Contains(out, "404") || !strings.Contains(errOut, "differs in: messages[0].content") {
		t.Fatalf("miss: %d\n%s\n%s", code, out, errOut)
	}
	if !strings.Contains(errOut, "some calls had no recording") {
		t.Fatalf("miss summary:\n%s", errOut)
	}
}

func TestLsShowPrune(t *testing.T) {
	up, _ := upstream(t)
	dir := filepath.Join(t.TempDir(), "rec")
	runKaset(t, "one,two", "-dir", dir, "-upstream", up.URL)

	var out, errOut bytes.Buffer
	if code := Main([]string{"ls", "-dir", dir}, &out, &errOut); code != 0 || strings.Count(out.String(), "chat-completions_") != 2 {
		t.Fatalf("ls: %d %s %s", code, out.String(), errOut.String())
	}
	name := strings.Fields(out.String())[0]

	out.Reset()
	if code := Main([]string{"show", "-dir", dir, name}, &out, &errOut); code != 0 ||
		!strings.Contains(out.String(), "POST /chat/completions") || !strings.Contains(out.String(), `"answer": "live"`) {
		t.Fatalf("show: %d\n%s", code, out.String())
	}
	if code := Main([]string{"show", "-dir", dir, "chat"}, &out, &errOut); code != 1 {
		t.Fatalf("ambiguous show: %d", code)
	}

	// The next run asks only "one", so "two" is no longer used.
	runKaset(t, "one", "-dir", dir, "-upstream", up.URL, "-mode", "replay")
	out.Reset()
	Main([]string{"prune", "-dir", dir, "-dry-run"}, &out, &errOut)
	if !strings.Contains(out.String(), "Would delete 1 of 2 recordings.") {
		t.Fatalf("dry run:\n%s", out.String())
	}
	out.Reset()
	Main([]string{"prune", "-dir", dir}, &out, &errOut)
	files, _ := filepath.Glob(filepath.Join(dir, "*.json"))
	if len(files) != 1 || !strings.Contains(out.String(), "Deleted 1 of 2 recordings.") {
		t.Fatalf("prune: %v\n%s", files, out.String())
	}
}

func TestUsageErrors(t *testing.T) {
	var out, errOut bytes.Buffer
	cases := [][]string{
		{},
		{"nope"},
		{"run", "-mode", "live", "--", "true"},
		{"run", "-upstream", "not a url", "--", "true"},
		{"run"},
		{"run", "-env", "NOEQUALS", "--", "true"},
		{"show"},
	}
	for _, args := range cases {
		if code := Main(args, &out, &errOut); code != 2 {
			t.Errorf("%v: exit %d", args, code)
		}
	}
	if code := Main([]string{"prune", "-dir", t.TempDir()}, &out, &errOut); code != 1 {
		t.Errorf("prune without a run: %d", code)
	}
	out.Reset()
	if Main([]string{"version"}, &out, &errOut) != 0 || out.String() != "kaset dev\n" {
		t.Errorf("version: %q", out.String())
	}
}

func TestChildExitCodeIsKept(t *testing.T) {
	var out, errOut bytes.Buffer
	t.Setenv("CI", "")
	code := Main([]string{"run", "-dir", t.TempDir(), "--", "sh", "-c", "exit 7"}, &out, &errOut)
	if code != 7 {
		t.Fatalf("exit %d", code)
	}
	if code := Main([]string{"run", "-dir", t.TempDir(), "--", "/no/such/program"}, &out, &errOut); code != 127 {
		t.Fatalf("missing program: %d", code)
	}
}
