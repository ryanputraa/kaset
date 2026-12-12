package proxy

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/ryanputraa/kaset/internal/cassette"
)

// fakeModel stands in for a model API. It counts calls and answers with the call number, so a
// replayed answer is easy to tell from a fresh one.
type fakeModel struct {
	calls   atomic.Int32
	lastKey atomic.Value
	status  atomic.Int32
}

func (f *fakeModel) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	n := f.calls.Add(1)
	f.lastKey.Store(r.Header.Get("Authorization"))
	if s := f.status.Load(); s != 0 {
		w.WriteHeader(int(s))
		fmt.Fprint(w, `{"error":{"message":"overloaded"}}`)
		return
	}
	var req struct {
		Stream bool `json:"stream"`
	}
	json.NewDecoder(r.Body).Decode(&req)
	w.Header().Set("Set-Cookie", "session=secret")
	w.Header().Set("X-Request-Id", "req-123")
	if req.Stream {
		w.Header().Set("Content-Type", "text/event-stream")
		for _, word := range []string{"Hel", "lo"} {
			fmt.Fprintf(w, "data: {\"delta\":%q,\"call\":%d}\n\n", word, n)
			w.(http.Flusher).Flush()
		}
		fmt.Fprint(w, "data: [DONE]\n\n")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	fmt.Fprintf(w, "{\n  \"path\": %q,\n  \"call\": %d\n}\n", r.URL.Path, n)
}

func setup(t *testing.T, mode Mode, dir string) (*Proxy, *fakeModel, string) {
	t.Helper()
	model := &fakeModel{}
	up := httptest.NewServer(model)
	t.Cleanup(up.Close)
	base, _ := url.Parse(up.URL + "/v1")
	store, err := cassette.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	p := &Proxy{Store: store, Upstream: base, Mode: mode, Ignore: []string{"user"}}
	srv := httptest.NewServer(p)
	t.Cleanup(srv.Close)
	return p, model, srv.URL
}

func post(t *testing.T, base, path, body string) (int, string, http.Header) {
	t.Helper()
	req, _ := http.NewRequest("POST", base+path, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer sk-real-key")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b), resp.Header
}

const chat = `{"model":"small","messages":[{"role":"user","content":"hi"}],"user":"run-1"}`

func TestRecordThenReplay(t *testing.T) {
	dir := t.TempDir()
	p, model, base := setup(t, Record, dir)
	code, body, hdr := post(t, base, "/chat/completions", chat)
	if code != 200 || !strings.Contains(body, `"call": 1`) || hdr.Get("X-Kaset") != "record" {
		t.Fatalf("record: %d %s %v", code, body, hdr)
	}
	if model.lastKey.Load() != "Bearer sk-real-key" {
		t.Fatal("authorization was not passed upstream")
	}
	if p.Stats().Recorded != 1 {
		t.Fatalf("stats: %+v", p.Stats())
	}

	files, _ := filepath.Glob(filepath.Join(dir, "*.json"))
	if len(files) != 1 || !strings.HasPrefix(filepath.Base(files[0]), "chat-completions_") {
		t.Fatalf("files: %v", files)
	}
	saved, _ := os.ReadFile(files[0])
	for _, secret := range []string{"sk-real-key", "session=secret", "req-123", "Authorization"} {
		if bytes.Contains(saved, []byte(secret)) {
			t.Fatalf("cassette contains %q:\n%s", secret, saved)
		}
	}

	p2, model2, base2 := setup(t, Replay, dir)
	// A different "user" and key order still match, since "user" is ignored.
	code, body, hdr = post(t, base2, "/chat/completions",
		`{"user":"run-2","messages":[{"content":"hi","role":"user"}],"model":"small"}`)
	if code != 200 || body != `{"path":"/v1/chat/completions","call":1}` || hdr.Get("X-Kaset") != "replay" {
		t.Fatalf("replay: %d %q %v", code, body, hdr)
	}
	if hdr.Get("Content-Type") != "application/json" || model2.calls.Load() != 0 {
		t.Fatalf("replay touched the network or lost the content type: %v", hdr)
	}
	if p2.Stats().Replayed != 1 {
		t.Fatalf("stats: %+v", p2.Stats())
	}
}

func TestReplayMissExplainsTheDifference(t *testing.T) {
	dir := t.TempDir()
	_, _, base := setup(t, Record, dir)
	post(t, base, "/chat/completions", chat)

	var log bytes.Buffer
	p, model, base2 := setup(t, Replay, dir)
	p.Log = &log
	changed := strings.Replace(chat, `"hi"`, `"hello"`, 1)
	code, body, _ := post(t, base2, "/chat/completions", changed)
	if code != 404 || model.calls.Load() != 0 {
		t.Fatalf("miss: %d %s", code, body)
	}
	var e struct {
		Error struct{ Message, Type string }
	}
	json.Unmarshal([]byte(body), &e)
	if e.Error.Type != "kaset_miss" || !strings.Contains(e.Error.Message, "differs in: messages[0].content") {
		t.Fatalf("error: %+v", e)
	}
	if !strings.Contains(log.String(), "MISS    POST /chat/completions") || p.Stats().Missed != 1 {
		t.Fatalf("log: %s", log.String())
	}

	_, body, _ = post(t, base2, "/embeddings", `{"input":"x"}`)
	if !strings.Contains(body, "Record it with --mode record or --mode auto") {
		t.Fatalf("no recording at all: %s", body)
	}
}

func TestAutoModeAndSequences(t *testing.T) {
	dir := t.TempDir()
	p, model, base := setup(t, Auto, dir)
	_, first, _ := post(t, base, "/chat/completions", chat)
	_, second, _ := post(t, base, "/chat/completions", chat)
	if !strings.Contains(first, `"call": 1`) || !strings.Contains(second, `"call": 2`) {
		t.Fatalf("auto first run: %s / %s", first, second)
	}
	if model.calls.Load() != 2 || p.Stats().Recorded != 2 {
		t.Fatalf("calls %d stats %+v", model.calls.Load(), p.Stats())
	}

	// Next run: both answers replay in order, and a third call repeats the last one.
	_, model2, base2 := setup(t, Replay, dir)
	var got []string
	for range 3 {
		_, b, _ := post(t, base2, "/chat/completions", chat)
		got = append(got, b)
	}
	if !strings.Contains(got[0], `"call":1`) || !strings.Contains(got[1], `"call":2`) || got[2] != got[1] {
		t.Fatalf("sequence: %v", got)
	}
	if model2.calls.Load() != 0 {
		t.Fatal("replay used the network")
	}

	p3, _, base3 := setup(t, Replay, dir)
	p3.NoRepeat = true
	for range 2 {
		post(t, base3, "/chat/completions", chat)
	}
	if code, _, _ := post(t, base3, "/chat/completions", chat); code != 404 {
		t.Fatalf("no-repeat third call: %d", code)
	}
}

func TestStreamsRecordAndReplayEventByEvent(t *testing.T) {
	dir := t.TempDir()
	stream := `{"model":"small","stream":true,"messages":[]}`
	_, _, base := setup(t, Record, dir)
	_, live, hdr := post(t, base, "/chat/completions", stream)
	if hdr.Get("Content-Type") != "text/event-stream" || !strings.Contains(live, "[DONE]") {
		t.Fatalf("live stream: %q", live)
	}

	_, model, base2 := setup(t, Replay, dir)
	req, _ := http.NewRequest("POST", base2+"/chat/completions", strings.NewReader(stream))
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var events []string
	sc := bufio.NewScanner(resp.Body)
	for sc.Scan() {
		if line := sc.Text(); line != "" {
			events = append(events, line)
		}
	}
	want := []string{`data: {"delta":"Hel","call":1}`, `data: {"delta":"lo","call":1}`, "data: [DONE]"}
	if strings.Join(events, "|") != strings.Join(want, "|") || model.calls.Load() != 0 {
		t.Fatalf("replayed events: %q", events)
	}
	if resp.Header.Get("Content-Type") != "text/event-stream" {
		t.Fatalf("content type: %s", resp.Header.Get("Content-Type"))
	}
}

func TestTemporaryErrorsAreNotRecorded(t *testing.T) {
	dir := t.TempDir()
	p, model, base := setup(t, Auto, dir)
	model.status.Store(503)
	if code, _, _ := post(t, base, "/chat/completions", chat); code != 503 {
		t.Fatalf("status %d", code)
	}
	if files, _ := filepath.Glob(filepath.Join(dir, "*.json")); len(files) != 0 || p.Stats().Recorded != 0 {
		t.Fatalf("503 was recorded: %v", files)
	}

	model.status.Store(400) // a client error is a real answer worth replaying
	post(t, base, "/chat/completions", chat)
	if files, _ := filepath.Glob(filepath.Join(dir, "*.json")); len(files) != 1 {
		t.Fatalf("400 was not recorded: %v", files)
	}

	p.RecordErrors = true
	model.status.Store(500)
	post(t, base, "/embeddings", `{}`)
	if files, _ := filepath.Glob(filepath.Join(dir, "*.json")); len(files) != 2 {
		t.Fatalf("with RecordErrors, 500 was not recorded: %v", files)
	}
}

func TestPassthroughAndUpstreamDown(t *testing.T) {
	dir := t.TempDir()
	p, model, base := setup(t, Passthrough, dir)
	post(t, base, "/chat/completions", chat)
	if model.calls.Load() != 1 || p.Stats().Forwarded != 1 {
		t.Fatal("not forwarded")
	}
	if files, _ := filepath.Glob(filepath.Join(dir, "*.json")); len(files) != 0 {
		t.Fatal("passthrough recorded")
	}

	dead := httptest.NewServer(http.NotFoundHandler())
	deadURL, _ := url.Parse(dead.URL)
	dead.Close()
	p.Upstream = deadURL
	code, body, _ := post(t, base, "/x", "{}")
	if code != 502 || !strings.Contains(body, "kaset_upstream") {
		t.Fatalf("upstream down: %d %s", code, body)
	}
}

func TestParseMode(t *testing.T) {
	for _, s := range []string{"replay", "RECORD", "auto", "passthrough"} {
		if _, err := ParseMode(s); err != nil {
			t.Error(s, err)
		}
	}
	if _, err := ParseMode("live"); err == nil {
		t.Error("live accepted")
	}
}
