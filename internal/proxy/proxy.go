// Package proxy is the HTTP server that sits between your code and a model API: it forwards
// and records, or answers from recordings without touching the network.
package proxy

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ryanputraa/kaset/internal/cassette"
)

// Mode says what the proxy does with a request.
type Mode string

const (
	// Replay answers only from recordings; a request with no recording gets an error.
	Replay Mode = "replay"
	// Record always forwards and saves the answer, replacing older recordings.
	Record Mode = "record"
	// Auto replays when there is a recording and records when there is not.
	Auto Mode = "auto"
	// Passthrough forwards and saves nothing.
	Passthrough Mode = "passthrough"
)

// ParseMode accepts the four mode names.
func ParseMode(s string) (Mode, error) {
	switch m := Mode(strings.ToLower(s)); m {
	case Replay, Record, Auto, Passthrough:
		return m, nil
	}
	return "", fmt.Errorf("unknown mode %q (use replay, record, auto or passthrough)", s)
}

// Proxy is an http.Handler.
type Proxy struct {
	Store    *cassette.Store
	Upstream *url.URL
	Mode     Mode
	// Ignore lists JSON body fields left out of the match, e.g. "user" or "metadata.trace_id".
	Ignore []string
	// RecordErrors also saves 5xx and 429 answers, which are usually passing trouble.
	RecordErrors bool
	// NoRepeat makes a request asked more times than it was recorded a miss, instead of
	// replaying its last answer again.
	NoRepeat bool
	// EventDelay is a pause between replayed stream events, to see streaming code work.
	EventDelay time.Duration
	Client     *http.Client
	Log        io.Writer

	replayed, recorded, forwarded, missed atomic.Int64
	logMu                                 sync.Mutex
}

// Stats counts what happened so far.
type Stats struct {
	Replayed, Recorded, Forwarded, Missed int64
}

func (p *Proxy) Stats() Stats {
	return Stats{p.replayed.Load(), p.recorded.Load(), p.forwarded.Load(), p.missed.Load()}
}

// hopHeaders are not passed on, per RFC 9110, plus Accept-Encoding so bodies arrive plain.
var hopHeaders = []string{
	"Connection", "Keep-Alive", "Proxy-Authenticate", "Proxy-Authorization", "Te", "Trailer",
	"Transfer-Encoding", "Upgrade", "Accept-Encoding",
}

// keptResponseHeaders are the only response headers written to cassettes: enough for clients to
// parse the answer, and nothing that identifies an account or a session.
var keptResponseHeaders = []string{"Content-Type"}

func (p *Proxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(io.LimitReader(r.Body, 64<<20))
	if err != nil {
		p.fail(w, http.StatusBadRequest, "could not read the request body: "+err.Error(), "kaset_error")
		return
	}
	ctype := r.Header.Get("Content-Type")
	key := cassette.Key(r.Method, r.URL.Path, r.URL.RawQuery, ctype, body, p.Ignore)

	if p.Mode == Replay || p.Mode == Auto {
		// Auto mode never repeats: a call beyond the recorded sequence is new, so it is
		// forwarded and added to the end.
		repeat := p.Mode == Replay && !p.NoRepeat
		if resp, ok := p.Store.Next(key, repeat); ok {
			p.replayed.Add(1)
			p.logf("replay  %s %s  %s", r.Method, r.URL.Path, key)
			p.writeRecorded(w, resp)
			return
		}
		if p.Mode == Replay {
			p.missed.Add(1)
			msg := p.explainMiss(r, ctype, body, key)
			p.logf("MISS    %s %s  %s\n        %s", r.Method, r.URL.Path, key, msg)
			p.fail(w, http.StatusNotFound, msg, "kaset_miss")
			return
		}
	}
	p.forward(w, r, body, key)
}

func (p *Proxy) forward(w http.ResponseWriter, r *http.Request, body []byte, key string) {
	target := *p.Upstream
	target.Path = strings.TrimSuffix(p.Upstream.Path, "/") + r.URL.Path
	target.RawPath = ""
	target.RawQuery = r.URL.RawQuery

	out, err := http.NewRequestWithContext(r.Context(), r.Method, target.String(), bytes.NewReader(body))
	if err != nil {
		p.fail(w, http.StatusBadGateway, err.Error(), "kaset_error")
		return
	}
	for k, vs := range r.Header {
		for _, v := range vs {
			out.Header.Add(k, v)
		}
	}
	for _, h := range hopHeaders {
		out.Header.Del(h)
	}
	out.Header.Set("Accept-Encoding", "identity")

	client := p.Client
	if client == nil {
		client = http.DefaultClient
	}
	start := time.Now()
	resp, err := client.Do(out)
	if err != nil {
		p.fail(w, http.StatusBadGateway, "upstream request failed: "+err.Error(), "kaset_upstream")
		return
	}
	defer resp.Body.Close()
	p.forwarded.Add(1)

	for k, vs := range resp.Header {
		for _, v := range vs {
			w.Header().Add(k, v)
		}
	}
	for _, h := range hopHeaders {
		w.Header().Del(h)
	}
	w.Header().Del("Content-Length")
	w.Header().Set("X-Kaset", string(p.Mode))
	w.WriteHeader(resp.StatusCode)

	rec := cassette.Response{Status: resp.StatusCode, Header: keep(resp.Header)}
	if isEventStream(resp.Header.Get("Content-Type")) {
		rec.Events, err = relayEvents(w, resp.Body)
	} else {
		var data []byte
		data, err = io.ReadAll(resp.Body)
		_, _ = w.Write(data)
		rec.Body = cassette.NewBody(data, resp.Header.Get("Content-Type"))
	}
	rec.DurationMS = time.Since(start).Milliseconds()
	if err != nil {
		p.logf("upstream body for %s %s was cut short (%v); not recorded", r.Method, r.URL.Path, err)
		return
	}

	if p.Mode == Passthrough {
		p.logf("forward %s %s  %d", r.Method, r.URL.Path, resp.StatusCode)
		return
	}
	if !p.RecordErrors && (resp.StatusCode >= 500 || resp.StatusCode == http.StatusTooManyRequests) {
		p.logf("forward %s %s  %d (not recorded: looks temporary)", r.Method, r.URL.Path, resp.StatusCode)
		return
	}
	req := cassette.Request{
		Method: r.Method,
		Path:   r.URL.Path,
		Query:  r.URL.RawQuery,
		Body:   cassette.NewBody(body, r.Header.Get("Content-Type")),
	}
	if ct := r.Header.Get("Content-Type"); ct != "" {
		req.Header = map[string]string{"Content-Type": ct}
	}
	if err := p.Store.Record(key, req, rec); err != nil {
		p.logf("could not save the recording for %s %s: %v", r.Method, r.URL.Path, err)
		return
	}
	p.recorded.Add(1)
	p.logf("record  %s %s  %s  %d", r.Method, r.URL.Path, key, resp.StatusCode)
}

// relayEvents copies a server-sent event stream to the client as it arrives, flushing after
// each event, and returns the events for the cassette.
func relayEvents(w http.ResponseWriter, body io.Reader) ([]string, error) {
	flusher, _ := w.(http.Flusher)
	reader := bufio.NewReader(body)
	var events []string
	var current strings.Builder
	for {
		line, err := reader.ReadString('\n')
		if line != "" {
			_, _ = io.WriteString(w, line)
			trimmed := strings.TrimRight(line, "\r\n")
			if trimmed == "" {
				if current.Len() > 0 {
					events = append(events, current.String())
					current.Reset()
				}
				if flusher != nil {
					flusher.Flush()
				}
			} else {
				if current.Len() > 0 {
					current.WriteByte('\n')
				}
				current.WriteString(trimmed)
			}
		}
		if err == io.EOF {
			if current.Len() > 0 {
				events = append(events, current.String())
			}
			if flusher != nil {
				flusher.Flush()
			}
			return events, nil
		}
		if err != nil {
			return events, err
		}
	}
}

func (p *Proxy) writeRecorded(w http.ResponseWriter, resp cassette.Response) {
	for k, v := range resp.Header {
		w.Header().Set(k, v)
	}
	w.Header().Set("X-Kaset", "replay")
	if len(resp.Events) > 0 {
		w.Header().Set("Cache-Control", "no-cache")
		w.WriteHeader(resp.Status)
		flusher, _ := w.(http.Flusher)
		for i, ev := range resp.Events {
			if i > 0 && p.EventDelay > 0 {
				time.Sleep(p.EventDelay)
			}
			_, _ = io.WriteString(w, ev+"\n\n")
			if flusher != nil {
				flusher.Flush()
			}
		}
		return
	}
	data := resp.Body.Bytes()
	w.Header().Set("Content-Length", fmt.Sprint(len(data)))
	w.WriteHeader(resp.Status)
	_, _ = w.Write(data)
}

// explainMiss says why a request has no recording: usually a field in the body changed.
func (p *Proxy) explainMiss(r *http.Request, ctype string, body []byte, key string) string {
	base := fmt.Sprintf("kaset has no recording for %s %s (key %s).", r.Method, r.URL.Path, key)
	candidates := p.Store.SamePath(r.Method, r.URL.Path)
	if len(candidates) == 0 {
		return base + " Record it with --mode record or --mode auto."
	}
	mine := cassette.CanonicalBody(ctype, body, p.Ignore)
	var best []string
	var bestFile string
	for _, c := range candidates {
		theirs := cassette.CanonicalBody(c.Request.Header["Content-Type"], c.Request.Body.Bytes(), p.Ignore)
		d := cassette.Differences(theirs, mine, 5)
		if bestFile == "" || len(d) < len(best) {
			best, bestFile = d, c.File()
		}
	}
	if len(best) == 0 {
		return base + " The closest recording has the same body but a different query string."
	}
	return fmt.Sprintf("%s The closest recording (%s) differs in: %s. If the change is expected, record again with --mode record; if a field changes on every run, add it with --ignore.",
		base, bestFile, strings.Join(best, ", "))
}

func (p *Proxy) fail(w http.ResponseWriter, status int, msg, kind string) {
	// The shape of an OpenAI-style error, so client libraries show the message.
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Kaset", "error")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{"error": map[string]string{"message": msg, "type": kind}})
}

func (p *Proxy) logf(format string, args ...any) {
	if p.Log == nil {
		return
	}
	p.logMu.Lock()
	defer p.logMu.Unlock()
	fmt.Fprintf(p.Log, "kaset: "+format+"\n", args...)
}

func keep(h http.Header) map[string]string {
	out := map[string]string{}
	for _, k := range keptResponseHeaders {
		if v := h.Get(k); v != "" {
			out[k] = v
		}
	}
	return out
}

func isEventStream(ct string) bool {
	return strings.HasPrefix(strings.ToLower(strings.TrimSpace(ct)), "text/event-stream")
}
