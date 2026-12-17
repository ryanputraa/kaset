// Package proxy is the HTTP server that sits between your code and a model API: it forwards
// and records, or answers from recordings without touching the network.
package proxy

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ryanputraa/reverb/internal/cassette"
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

// DefaultMaxBodyBytes is the largest request body the proxy accepts when MaxBodyBytes is 0.
const DefaultMaxBodyBytes = 64 << 20

// Proxy is an http.Handler that records and replays the requests it receives.
type Proxy struct {
	// Store holds the recordings, and its ignore list decides which body fields matching skips.
	Store *cassette.Store
	// Upstream is the real API's base URL. A request for /chat/completions is forwarded to the
	// upstream path with /chat/completions added, and any query on Upstream is kept.
	Upstream *url.URL
	Mode     Mode
	// RecordErrors also saves answers that usually say more about the moment or the setup than
	// about the request: 401, 403, 408, 429 and 5xx.
	RecordErrors bool
	// NoRepeat makes a request asked more times than it was recorded a miss, instead of
	// replaying its last answer again.
	NoRepeat bool
	// EventDelay is a pause between replayed stream events, to see streaming code work.
	EventDelay time.Duration
	// MaxBodyBytes caps the size of a request body; 0 means DefaultMaxBodyBytes.
	MaxBodyBytes int64
	// Client sends forwarded requests; nil means http.DefaultClient.
	Client *http.Client
	// Log receives one line per request; nil discards them.
	Log io.Writer
	// Quiet logs only misses, failures and answers that were not recorded.
	Quiet bool

	replayed, recorded, forwarded, missed atomic.Int64
	logMu                                 sync.Mutex
}

// Stats counts what happened so far.
type Stats struct {
	Replayed, Recorded, Forwarded, Missed int64
}

// Stats returns the counts so far. It is safe to call while requests are being served.
func (p *Proxy) Stats() Stats {
	return Stats{p.replayed.Load(), p.recorded.Load(), p.forwarded.Load(), p.missed.Load()}
}

// hopHeaders are not passed on, per RFC 9110, plus Accept-Encoding so bodies arrive plain.
var hopHeaders = []string{
	"Connection", "Keep-Alive", "Proxy-Authenticate", "Proxy-Authorization", "Proxy-Connection",
	"Te", "Trailer", "Transfer-Encoding", "Upgrade", "Accept-Encoding",
}

// keptResponseHeaders are the only response headers written to cassettes: enough for clients to
// parse the answer, and nothing that identifies an account or a session.
var keptResponseHeaders = []string{"Content-Type"}

// ServeHTTP answers one request from a recording, or forwards it, depending on the mode.
func (p *Proxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	limit := p.MaxBodyBytes
	if limit <= 0 {
		limit = DefaultMaxBodyBytes
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, limit+1))
	if err != nil {
		p.fail(w, http.StatusBadRequest, "could not read the request body: "+err.Error(), "reverb_error")
		return
	}
	if int64(len(body)) > limit {
		p.fail(w, http.StatusRequestEntityTooLarge,
			fmt.Sprintf("the request body is larger than reverb's limit of %d bytes", limit), "reverb_error")
		return
	}
	path := r.URL.EscapedPath()
	ctype := r.Header.Get("Content-Type")
	key := p.Store.Key(r.Method, path, r.URL.RawQuery, ctype, body)

	if p.Mode == Replay || p.Mode == Auto {
		// Auto mode never repeats: a call beyond the recorded sequence is new, so it is
		// forwarded and added to the end.
		repeat := p.Mode == Replay && !p.NoRepeat
		if resp, ok := p.Store.Next(key, repeat); ok {
			p.replayed.Add(1)
			p.info("replay  %s %s  %s", r.Method, path, key)
			p.writeRecorded(w, r, resp)
			return
		}
		if p.Mode == Replay {
			p.missed.Add(1)
			msg := p.explainMiss(r.Method, path, r.URL.RawQuery, ctype, body, key)
			p.warn("MISS    %s %s  %s\n        %s", r.Method, path, key, msg)
			p.fail(w, http.StatusNotFound, msg, "reverb_miss")
			return
		}
	}
	p.forward(w, r, path, body, key)
}

func (p *Proxy) forward(w http.ResponseWriter, r *http.Request, path string, body []byte, key string) {
	target := *p.Upstream
	target.Path = strings.TrimSuffix(p.Upstream.Path, "/") + r.URL.Path
	target.RawPath = strings.TrimSuffix(p.Upstream.EscapedPath(), "/") + path
	target.RawQuery = joinQuery(p.Upstream.RawQuery, r.URL.RawQuery)

	out, err := http.NewRequestWithContext(r.Context(), r.Method, target.String(), bytes.NewReader(body))
	if err != nil {
		p.fail(w, http.StatusBadGateway, err.Error(), "reverb_error")
		return
	}
	out.Header = r.Header.Clone()
	removeHopHeaders(out.Header)
	out.Header.Set("Accept-Encoding", "identity")

	client := p.Client
	if client == nil {
		client = http.DefaultClient
	}
	start := time.Now()
	resp, err := client.Do(out)
	if err != nil {
		p.warn("upstream request for %s %s failed: %v", r.Method, path, err)
		p.fail(w, http.StatusBadGateway, "upstream request failed: "+err.Error(), "reverb_upstream")
		return
	}
	defer func() { _ = resp.Body.Close() }()
	p.forwarded.Add(1)

	// Accept-Encoding asked for a plain body, but some servers compress anyway. A gzip body is
	// unpacked so the recording is readable and replays without a Content-Encoding header;
	// any other encoding is passed on untouched and not recorded.
	upstreamBody := io.Reader(resp.Body)
	encoding := strings.ToLower(strings.TrimSpace(resp.Header.Get("Content-Encoding")))
	switch encoding {
	case "", "identity":
	case "gzip", "x-gzip":
		gz, err := gzip.NewReader(resp.Body)
		switch {
		case errors.Is(err, io.EOF):
			upstreamBody = bytes.NewReader(nil)
		case err != nil:
			p.warn("upstream sent a gzip body for %s %s that could not be read: %v", r.Method, path, err)
			p.fail(w, http.StatusBadGateway, "upstream sent a gzip body reverb could not read: "+err.Error(), "reverb_upstream")
			return
		default:
			defer func() { _ = gz.Close() }()
			upstreamBody = gz
		}
		resp.Header.Del("Content-Encoding")
		encoding = ""
	}

	for k, vs := range resp.Header {
		for _, v := range vs {
			w.Header().Add(k, v)
		}
	}
	removeHopHeaders(w.Header())
	w.Header().Del("Content-Length")
	w.Header().Set("X-Reverb", string(p.Mode))
	w.WriteHeader(resp.StatusCode)

	rec := cassette.Response{Status: resp.StatusCode, Header: keep(resp.Header)}
	if isEventStream(resp.Header.Get("Content-Type")) && encoding == "" {
		rec.Events, err = relayEvents(w, upstreamBody)
	} else {
		var data []byte
		data, err = io.ReadAll(upstreamBody)
		_, _ = w.Write(data)
		rec.Body = cassette.NewBody(data, resp.Header.Get("Content-Type"))
	}
	rec.DurationMS = time.Since(start).Milliseconds()
	if err != nil {
		p.warn("upstream body for %s %s was cut short (%v); not recorded", r.Method, path, err)
		return
	}

	switch {
	case p.Mode == Passthrough:
		p.info("forward %s %s  %d", r.Method, path, resp.StatusCode)
		return
	case encoding != "":
		p.warn("forward %s %s  %d (not recorded: body is compressed with %q)", r.Method, path, resp.StatusCode, encoding)
		return
	case !p.RecordErrors && !worthRecording(resp.StatusCode):
		p.warn("forward %s %s  %d (not recorded: looks temporary or like a setup problem; -record-errors keeps it)",
			r.Method, path, resp.StatusCode)
		return
	}
	req := cassette.Request{
		Method: r.Method,
		Path:   path,
		Query:  r.URL.RawQuery,
		Body:   cassette.NewBody(body, r.Header.Get("Content-Type")),
	}
	if ct := r.Header.Get("Content-Type"); ct != "" {
		req.Header = map[string]string{"Content-Type": ct}
	}
	if err := p.Store.Record(key, req, rec); err != nil {
		p.warn("could not save the recording for %s %s: %v", r.Method, path, err)
		return
	}
	p.recorded.Add(1)
	p.info("record  %s %s  %s  %d", r.Method, path, key, resp.StatusCode)
}

// worthRecording is false for answers that describe the moment or the setup rather than the
// request: a missing or wrong API key, a timeout, rate limiting and server trouble. Recording
// one of those would replay the failure forever.
func worthRecording(status int) bool {
	switch status {
	case http.StatusUnauthorized, http.StatusForbidden, http.StatusRequestTimeout, http.StatusTooManyRequests:
		return false
	}
	return status < 500
}

// removeHopHeaders deletes the hop-by-hop headers, including any named in Connection.
func removeHopHeaders(h http.Header) {
	for _, v := range h.Values("Connection") {
		for _, name := range strings.Split(v, ",") {
			if name = strings.TrimSpace(name); name != "" {
				h.Del(name)
			}
		}
	}
	for _, name := range hopHeaders {
		h.Del(name)
	}
}

// joinQuery puts the upstream URL's own query, such as an api-version, before the request's.
func joinQuery(base, req string) string {
	switch {
	case base == "":
		return req
	case req == "":
		return base
	}
	return base + "&" + req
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

func (p *Proxy) writeRecorded(w http.ResponseWriter, r *http.Request, resp cassette.Response) {
	for k, v := range resp.Header {
		w.Header().Set(k, v)
	}
	w.Header().Set("X-Reverb", "replay")
	if len(resp.Events) > 0 {
		w.Header().Set("Cache-Control", "no-cache")
		w.WriteHeader(resp.Status)
		flusher, _ := w.(http.Flusher)
		for i, ev := range resp.Events {
			if i > 0 && p.EventDelay > 0 {
				select {
				case <-time.After(p.EventDelay):
				case <-r.Context().Done():
					return // the client went away
				}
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
func (p *Proxy) explainMiss(method, path, query, ctype string, body []byte, key string) string {
	base := fmt.Sprintf("reverb has no recording for %s %s (key %s).", method, path, key)
	if n := p.Store.Len(key); n > 0 {
		return fmt.Sprintf("reverb has a recording for %s %s (key %s), but its %d recorded answer(s) were all replayed already and -no-repeat is set. Record again with -mode record to capture every call.",
			method, path, key, n)
	}
	candidates := p.Store.SamePath(method, path)
	if len(candidates) == 0 {
		return base + " Nothing was recorded for this path yet; record it with -mode record or -mode auto."
	}
	ignore := p.Store.Ignore()
	mine := cassette.CanonicalBody(ctype, body, ignore)
	var best []string
	var closest cassette.Candidate
	for i, c := range candidates {
		theirs := cassette.CanonicalBody(c.Request.Header["Content-Type"], c.Request.Body.Bytes(), ignore)
		d := cassette.Differences(theirs, mine, 5)
		if i == 0 || len(d) < len(best) {
			best, closest = d, c
		}
	}
	if len(best) == 0 {
		return fmt.Sprintf("%s The closest recording (%s) has the same body but a different query string: recorded %q, got %q.",
			base, closest.File, closest.Request.Query, query)
	}
	return fmt.Sprintf("%s The closest recording (%s) differs in: %s. If the change is expected, record again with -mode record; if a field changes on every run, leave it out of matching with -ignore.",
		base, closest.File, strings.Join(best, ", "))
}

func (p *Proxy) fail(w http.ResponseWriter, status int, msg, kind string) {
	// The shape of an OpenAI-style error, so client libraries show the message.
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Reverb", "error")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{"error": map[string]string{"message": msg, "type": kind}})
}

// info logs a routine line, which Quiet leaves out.
func (p *Proxy) info(format string, args ...any) {
	if !p.Quiet {
		p.warn(format, args...)
	}
}

// warn logs a line worth seeing even when Quiet is set.
func (p *Proxy) warn(format string, args ...any) {
	if p.Log == nil {
		return
	}
	p.logMu.Lock()
	defer p.logMu.Unlock()
	_, _ = fmt.Fprintf(p.Log, "reverb: "+format+"\n", args...)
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
