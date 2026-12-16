package proxy

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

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
	_ = json.NewDecoder(r.Body).Decode(&req)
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
	req, _ := http.NewRequest(http.MethodPost, base+path, strings.NewReader(body))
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
	if err := json.Unmarshal([]byte(body), &e); err != nil {
		t.Fatal(err)
	}
	if e.Error.Type != "kaset_miss" || !strings.Contains(e.Error.Message, "differs in: messages[0].content") {
		t.Fatalf("error: %+v", e)
	}
	if !strings.Contains(log.String(), "MISS    POST /chat/completions") || p.Stats().Missed != 1 {
		t.Fatalf("log: %s", log.String())
	}

	_, body, _ = post(t, base2, "/embeddings", `{"input":"x"}`)
	if !strings.Contains(body, "Nothing was recorded for this path yet") {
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
	req, _ := http.NewRequest(http.MethodPost, base2+"/chat/completions", strings.NewReader(stream))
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

// serveUpstream starts a model API stand-in with the given handler and a proxy in front of it.
func serveUpstream(t *testing.T, mode Mode, h http.HandlerFunc) (*Proxy, string) {
	t.Helper()
	up := httptest.NewServer(h)
	t.Cleanup(up.Close)
	base, _ := url.Parse(up.URL + "/v1?api-version=2024-10-21")
	store, err := cassette.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	p := &Proxy{Store: store, Upstream: base, Mode: mode}
	srv := httptest.NewServer(p)
	t.Cleanup(srv.Close)
	return p, srv.URL
}

func cassetteFiles(t *testing.T, p *Proxy) []string {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(p.Store.Dir, "*.json"))
	if err != nil {
		t.Fatal(err)
	}
	return files
}

// Regression: bodies over the limit were cut silently and the rest forwarded as if whole.
func TestOversizedBodyIsRefused(t *testing.T) {
	p, model, base := setup(t, Auto, t.TempDir())
	p.MaxBodyBytes = 16
	code, body, _ := post(t, base, "/chat/completions", chat)
	if code != http.StatusRequestEntityTooLarge || !strings.Contains(body, "limit of 16 bytes") || model.calls.Load() != 0 {
		t.Fatalf("%d %s, upstream calls %d", code, body, model.calls.Load())
	}
	if code, _, _ := post(t, base, "/chat/completions", `{"a":1}`); code != 200 {
		t.Fatalf("small body: %d", code)
	}
}

// Regression: an encoded slash in the path was decoded before forwarding, and a query on the
// upstream URL (such as Azure's api-version) was dropped.
func TestPathEncodingAndUpstreamQuery(t *testing.T) {
	var seen atomic.Value
	p, base := serveUpstream(t, Record, func(w http.ResponseWriter, r *http.Request) {
		seen.Store(r.RequestURI)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{}`)
	})
	if code, _, _ := post(t, base, "/models/org%2Fname?b=2&a=1", `{}`); code != 200 {
		t.Fatalf("status %d", code)
	}
	if got := seen.Load(); got != "/v1/models/org%2Fname?api-version=2024-10-21&b=2&a=1" {
		t.Fatalf("upstream saw %v", got)
	}
	files := cassetteFiles(t, p)
	if len(files) != 1 || !strings.HasPrefix(filepath.Base(files[0]), "models-org-2fname_") {
		t.Fatalf("files: %v", files)
	}
	// The decoded form is a different resource, so it must not match the recording.
	p.Mode = Replay
	if code, _, _ := post(t, base, "/models/org/name?a=1&b=2", `{}`); code != 404 {
		t.Fatalf("decoded path matched: %d", code)
	}
	if code, _, _ := post(t, base, "/models/org%2Fname?a=1&b=2", `{}`); code != 200 {
		t.Fatalf("reordered query did not match: %d", code)
	}
}

func gzipped(t *testing.T, s string) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	if _, err := io.WriteString(zw, s); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

// Regression: a server that compressed anyway had its gzip bytes stored as base64 and replayed
// without a Content-Encoding header, which clients could not read.
func TestGzipAnswersAreUnpacked(t *testing.T) {
	plain := `{"choices":[{"message":{"content":"hi"}}]}`
	events := "data: {\"delta\":\"a\"}\n\ndata: [DONE]\n\n"
	p, base := serveUpstream(t, Auto, func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Accept-Encoding") != "identity" {
			t.Errorf("accept-encoding %q", r.Header.Get("Accept-Encoding"))
		}
		w.Header().Set("Content-Encoding", "gzip")
		if strings.Contains(r.URL.Path, "stream") {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = w.Write(gzipped(t, events))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(gzipped(t, plain))
	})
	// Go's client would unpack gzip by itself, so read with compression turned off.
	client := &http.Client{Transport: &http.Transport{DisableCompression: true}}
	get := func(path string) (string, http.Header) {
		t.Helper()
		resp, err := client.Post(base+path, "application/json", strings.NewReader(`{}`))
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		b, _ := io.ReadAll(resp.Body)
		return string(b), resp.Header
	}
	for _, path := range []string{"/chat", "/stream"} {
		body, hdr := get(path)
		if hdr.Get("Content-Encoding") != "" || !strings.Contains(body, "[DONE]") && body != plain {
			t.Fatalf("%s live: %q %v", path, body, hdr)
		}
	}
	files := cassetteFiles(t, p)
	if len(files) != 2 {
		t.Fatalf("files: %v", files)
	}
	for _, f := range files {
		data, _ := os.ReadFile(f)
		if bytes.Contains(data, []byte("base64")) || bytes.Contains(data, []byte("Content-Encoding")) {
			t.Fatalf("%s:\n%s", f, data)
		}
	}
	p.Mode = Replay
	if body, hdr := get("/chat"); body != plain || hdr.Get("Content-Encoding") != "" {
		t.Fatalf("replay: %q %v", body, hdr)
	}
	if body, _ := get("/stream"); body != events {
		t.Fatalf("replayed stream: %q", body)
	}
}

func TestOtherEncodingsPassThroughUnrecorded(t *testing.T) {
	var log bytes.Buffer
	p, base := serveUpstream(t, Auto, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Encoding", "br")
		_, _ = w.Write([]byte{1, 2, 3})
	})
	p.Log = &log
	p.Quiet = true
	resp, err := (&http.Client{Transport: &http.Transport{DisableCompression: true}}).Post(base+"/x", "application/json", strings.NewReader(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.Header.Get("Content-Encoding") != "br" || !bytes.Equal(b, []byte{1, 2, 3}) {
		t.Fatalf("passed on %v %v", resp.Header, b)
	}
	if len(cassetteFiles(t, p)) != 0 || !strings.Contains(log.String(), `compressed with "br"`) {
		t.Fatalf("recorded, or not explained: %s", log.String())
	}
}

func TestBrokenGzipIsAnUpstreamError(t *testing.T) {
	p, base := serveUpstream(t, Auto, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Encoding", "gzip")
		_, _ = io.WriteString(w, "definitely not gzip")
	})
	code, body, _ := post(t, base, "/x", `{}`)
	if code != http.StatusBadGateway || !strings.Contains(body, "gzip") || len(cassetteFiles(t, p)) != 0 {
		t.Fatalf("%d %s", code, body)
	}
	// An empty body marked gzip is fine.
	_, base = serveUpstream(t, Auto, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Encoding", "gzip")
		w.WriteHeader(http.StatusNoContent)
	})
	if code, _, _ := post(t, base, "/x", `{}`); code != http.StatusNoContent {
		t.Fatalf("empty gzip: %d", code)
	}
}

// Regression: a run without an API key recorded the 401 and replayed it from then on.
func TestAuthFailuresAreNotRecorded(t *testing.T) {
	for _, status := range []int{401, 403, 408, 429, 500, 503} {
		p, model, base := setup(t, Auto, t.TempDir())
		model.status.Store(int32(status))
		post(t, base, "/chat/completions", chat)
		if len(cassetteFiles(t, p)) != 0 {
			t.Errorf("%d was recorded", status)
		}
	}
	for _, status := range []int{400, 404, 422} {
		p, model, base := setup(t, Auto, t.TempDir())
		model.status.Store(int32(status))
		post(t, base, "/chat/completions", chat)
		if len(cassetteFiles(t, p)) != 1 {
			t.Errorf("%d was not recorded", status)
		}
	}
}

// Regression: with -no-repeat, a used-up sequence was explained as "a different query string".
func TestMissExplanations(t *testing.T) {
	dir := t.TempDir()
	_, _, base := setup(t, Record, dir)
	post(t, base, "/chat/completions?v=1", chat)

	p, _, base := setup(t, Replay, dir)
	p.NoRepeat = true
	post(t, base, "/chat/completions?v=1", chat)
	_, body, _ := post(t, base, "/chat/completions?v=1", chat)
	if !strings.Contains(body, "1 recorded answer(s) were all replayed already") || !strings.Contains(body, "-no-repeat") {
		t.Fatalf("used-up sequence: %s", body)
	}
	_, body, _ = post(t, base, "/chat/completions?v=2", chat)
	if !strings.Contains(body, `different query string: recorded \"v=1\", got \"v=2\"`) {
		t.Fatalf("query only: %s", body)
	}
}

func TestHopHeadersAreNotForwarded(t *testing.T) {
	var got http.Header
	_, base := serveUpstream(t, Passthrough, func(w http.ResponseWriter, r *http.Request) {
		got = r.Header.Clone()
		w.Header().Set("Connection", "X-Upstream-Hop")
		w.Header().Set("X-Upstream-Hop", "1")
		w.Header().Set("X-Upstream-Kept", "1")
	})
	req, _ := http.NewRequest(http.MethodGet, base+"/models", nil)
	req.Header.Set("Connection", "X-Secret-Hop")
	req.Header.Set("X-Secret-Hop", "1")
	req.Header.Set("Proxy-Authorization", "Basic x")
	req.Header.Set("Authorization", "Bearer sk")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if got.Get("X-Secret-Hop") != "" || got.Get("Proxy-Authorization") != "" || got.Get("Authorization") != "Bearer sk" {
		t.Fatalf("upstream got %v", got)
	}
	if resp.Header.Get("X-Upstream-Hop") != "" || resp.Header.Get("X-Upstream-Kept") != "1" {
		t.Fatalf("client got %v", resp.Header)
	}
}

func TestBodiesThatAreNotJSON(t *testing.T) {
	p, base := serveUpstream(t, Record, func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "text/plain")
		_, _ = fmt.Fprintf(w, "%s:%d", r.Method, len(b))
	})
	do := func(method, ctype, body string) string {
		t.Helper()
		req, _ := http.NewRequest(method, base+"/x", strings.NewReader(body))
		if ctype != "" {
			req.Header.Set("Content-Type", ctype)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		b, _ := io.ReadAll(resp.Body)
		return resp.Header.Get("X-Kaset") + " " + string(b)
	}
	for _, mode := range []Mode{Record, Replay} {
		p.Mode = mode
		want := string(mode) + " "
		if got := do(http.MethodGet, "", ""); got != want+"GET:0" {
			t.Fatalf("empty GET: %s", got)
		}
		if got := do(http.MethodPost, "text/plain", "hello"); got != want+"POST:5" {
			t.Fatalf("text: %s", got)
		}
		if got := do(http.MethodPost, "application/octet-stream", "\xff\x00"); got != want+"POST:2" {
			t.Fatalf("binary: %s", got)
		}
	}
	if got := do(http.MethodPost, "text/plain", "other"); !strings.HasPrefix(got, "error ") {
		t.Fatalf("a different text body matched: %s", got)
	}
}

// Concurrent identical requests in auto mode are each forwarded once and recorded in order of
// arrival, so a later replay gives as many answers as there were calls.
func TestConcurrentIdenticalRequests(t *testing.T) {
	dir := t.TempDir()
	p, model, base := setup(t, Auto, dir)
	const n = 8
	var wg sync.WaitGroup
	for range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if code, _, _ := post(t, base, "/chat/completions", chat); code != 200 {
				t.Errorf("status %d", code)
			}
		}()
	}
	wg.Wait()
	if model.calls.Load() != n || p.Stats().Recorded != n {
		t.Fatalf("calls %d, stats %+v", model.calls.Load(), p.Stats())
	}
	store, _ := cassette.Open(dir)
	if all := store.All(); len(all) != 1 || len(all[0].Responses) != n {
		t.Fatalf("cassettes: %d", len(all))
	}
}

func TestCutShortStreamIsNotRecorded(t *testing.T) {
	var log bytes.Buffer
	p, base := serveUpstream(t, Auto, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: one\n\n")
		w.(http.Flusher).Flush()
		panic(http.ErrAbortHandler) // drop the connection mid-stream
	})
	p.Log = &log
	post(t, base, "/chat/completions", `{"stream":true}`)
	if len(cassetteFiles(t, p)) != 0 || !strings.Contains(log.String(), "cut short") {
		t.Fatalf("log: %s", log.String())
	}
}

func TestEventDelayAndQuietLog(t *testing.T) {
	dir := t.TempDir()
	_, _, base := setup(t, Record, dir)
	stream := `{"stream":true}`
	post(t, base, "/chat/completions", stream)

	var log bytes.Buffer
	p, _, base := setup(t, Replay, dir)
	p.EventDelay = 20 * time.Millisecond
	p.Log, p.Quiet = &log, true
	start := time.Now()
	post(t, base, "/chat/completions", stream)
	if elapsed := time.Since(start); elapsed < 40*time.Millisecond {
		t.Fatalf("three events with a 20ms delay took %v", elapsed)
	}
	post(t, base, "/embeddings", `{}`)
	if strings.Contains(log.String(), "replay ") || !strings.Contains(log.String(), "MISS") {
		t.Fatalf("quiet log:\n%s", log.String())
	}
}

func TestEventDelayStopsWhenTheClientLeaves(t *testing.T) {
	dir := t.TempDir()
	_, _, base := setup(t, Record, dir)
	post(t, base, "/chat/completions", `{"stream":true}`)

	p, _, base := setup(t, Replay, dir)
	p.EventDelay = time.Hour
	ctx, cancel := context.WithCancel(context.Background())
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, base+"/chat/completions", strings.NewReader(`{"stream":true}`))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	line, _ := bufio.NewReader(resp.Body).ReadString('\n')
	if !strings.HasPrefix(line, "data: ") {
		t.Fatalf("first event: %q", line)
	}
	done := make(chan struct{})
	go func() {
		_, _ = io.Copy(io.Discard, resp.Body)
		close(done)
	}()
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("replay kept waiting after the client left")
	}
}
