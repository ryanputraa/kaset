// Package cassette stores recorded HTTP exchanges as readable JSON files, one per distinct
// request, and finds them again by a key built from the request's meaningful parts.
package cassette

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"mime"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
)

// Version is the file format version written in every cassette.
const Version = 1

// Body holds a request or response body in the most readable form that is still exact: JSON
// as JSON, other text as a string, and anything else as base64.
type Body struct {
	JSON   json.RawMessage `json:"json,omitempty"`
	Text   *string         `json:"text,omitempty"`
	Base64 string          `json:"base64,omitempty"`
}

// NewBody picks the form for raw bytes with the given Content-Type.
func NewBody(raw []byte, contentType string) Body {
	if len(raw) == 0 {
		return Body{}
	}
	if isJSON(contentType) && json.Valid(raw) {
		// Kept as JSON so the file is easy to read and diff. It replays compacted: the same
		// value, though not always the same bytes.
		var buf bytes.Buffer
		if json.Compact(&buf, raw) == nil {
			return Body{JSON: json.RawMessage(buf.Bytes())}
		}
	}
	if utf8.Valid(raw) {
		s := string(raw)
		return Body{Text: &s}
	}
	return Body{Base64: base64.StdEncoding.EncodeToString(raw)}
}

// Bytes returns the body as sent on the wire.
func (b Body) Bytes() []byte {
	switch {
	case b.JSON != nil:
		var buf bytes.Buffer
		if json.Compact(&buf, b.JSON) == nil {
			return buf.Bytes()
		}
		return b.JSON
	case b.Text != nil:
		return []byte(*b.Text)
	case b.Base64 != "":
		raw, err := base64.StdEncoding.DecodeString(b.Base64)
		if err != nil {
			return nil
		}
		return raw
	}
	return nil
}

// Request is what was asked, kept for people reading the file and for explaining misses.
type Request struct {
	Method string            `json:"method"`
	Path   string            `json:"path"`
	Query  string            `json:"query,omitempty"`
	Header map[string]string `json:"headers,omitempty"`
	Body   Body              `json:"body"`
}

// Response is one recorded answer.
type Response struct {
	Status int               `json:"status"`
	Header map[string]string `json:"headers,omitempty"`
	Body   Body              `json:"body"`
	// Events holds a server-sent event stream, one event per entry without the blank line that
	// ends it, so a stream replays event by event.
	Events     []string `json:"events,omitempty"`
	DurationMS int64    `json:"duration_ms"`
}

// Cassette is one file: a request and the answers it got, in order.
type Cassette struct {
	Version   int        `json:"version"`
	Key       string     `json:"key"`
	Recorded  time.Time  `json:"recorded"`
	Request   Request    `json:"request"`
	Responses []Response `json:"responses"`

	file string
}

// Store reads and writes the cassettes in one directory.
type Store struct {
	Dir string

	mu       sync.Mutex
	byKey    map[string]*Cassette
	next     map[string]int  // which response to replay next, per key
	recorded map[string]bool // keys rewritten during this run
	used     map[string]bool
}

// Open reads every cassette in dir. A missing dir is an empty store.
func Open(dir string) (*Store, error) {
	s := &Store{Dir: dir}
	return s, s.load()
}

func (s *Store) load() error {
	s.byKey = map[string]*Cassette{}
	s.next = map[string]int{}
	s.recorded = map[string]bool{}
	s.used = map[string]bool{}
	entries, err := os.ReadDir(s.Dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	for _, e := range entries {
		if e.IsDir() || filepath.Ext(e.Name()) != ".json" {
			continue
		}
		path := filepath.Join(s.Dir, e.Name())
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		var c Cassette
		if err := json.Unmarshal(data, &c); err != nil {
			return fmt.Errorf("%s: %w", path, err)
		}
		if c.Version != Version || c.Key == "" {
			return fmt.Errorf("%s: not a kaset cassette (version %d)", path, c.Version)
		}
		c.file = path
		s.byKey[c.Key] = &c
	}
	return nil
}

// Next returns the next recorded answer for key. Once a sequence is used up, the last answer
// repeats when repeat is true.
func (s *Store) Next(key string, repeat bool) (Response, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	c, ok := s.byKey[key]
	if !ok || len(c.Responses) == 0 {
		return Response{}, false
	}
	i := s.next[key]
	if i >= len(c.Responses) {
		if !repeat {
			return Response{}, false
		}
		i = len(c.Responses) - 1
	} else {
		s.next[key] = i + 1
	}
	s.used[key] = true
	return c.Responses[i], true
}

// Len returns how many answers are recorded for key, 0 when there is no recording.
func (s *Store) Len(key string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	if c, ok := s.byKey[key]; ok {
		return len(c.Responses)
	}
	return 0
}

// Record saves an answer. The first answer recorded for a key in a run replaces whatever the
// file held; later ones in the same run are added after it, so a request asked three times
// replays three answers in order.
func (s *Store) Record(key string, req Request, resp Response) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	c, ok := s.byKey[key]
	if !ok || !s.recorded[key] {
		// Keep the existing replay position so auto mode can fill the end of a sequence.
		if ok && s.next[key] > 0 {
			c.Responses = append(c.Responses[:s.next[key]], resp)
			s.next[key]++
		} else {
			file := ""
			if ok {
				file = c.file
			}
			c = &Cassette{Version: Version, Key: key, Request: req, Responses: []Response{resp}, file: file}
			s.byKey[key] = c
			s.next[key] = 1
		}
	} else {
		c.Responses = append(c.Responses, resp)
		s.next[key] = len(c.Responses)
	}
	s.recorded[key] = true
	s.used[key] = true
	c.Recorded = time.Now().UTC().Truncate(time.Second)
	return s.write(c)
}

func (s *Store) write(c *Cassette) error {
	if c.file == "" {
		c.file = filepath.Join(s.Dir, FileName(c.Request, c.Key))
	}
	data, err := Marshal(c)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(s.Dir, 0o755); err != nil {
		return err
	}
	// Written to a temporary file first so a crash never leaves half a cassette behind.
	tmp := c.file + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return err
	}
	if err := os.Rename(tmp, c.file); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return nil
}

// Marshal renders a cassette the way it is stored: indented, ending in a newline, and with
// characters such as <, > and & left as they are rather than escaped, so model output that
// contains markup stays readable in the file.
func Marshal(c *Cassette) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(c); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// Used lists the keys replayed or recorded so far, sorted.
func (s *Store) Used() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return sortedKeys(s.used)
}

// All returns every cassette, sorted by file name.
func (s *Store) All() []*Cassette {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]*Cassette, 0, len(s.byKey))
	for _, c := range s.byKey {
		out = append(out, c)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].file < out[j].file })
	return out
}

// File is where the cassette is stored.
func (c *Cassette) File() string { return c.file }

// Candidate is a recorded request that a missed request can be compared with.
type Candidate struct {
	File    string
	Request Request
}

// SamePath returns the recorded requests with the same method and path, sorted by file name,
// for explaining a miss.
func (s *Store) SamePath(method, path string) []Candidate {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []Candidate
	for _, c := range s.byKey {
		if c.Request.Method == method && c.Request.Path == path {
			out = append(out, Candidate{File: c.file, Request: c.Request})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].File < out[j].File })
	return out
}

var nonWord = regexp.MustCompile(`[^a-z0-9]+`)

// FileName is "<path words>_<key>.json", e.g. "chat-completions_3f9a1c0b2e7d4a11.json".
func FileName(req Request, key string) string {
	p := strings.ToLower(req.Path)
	p = strings.TrimPrefix(p, "/v1")
	slug := strings.Trim(nonWord.ReplaceAllString(p, "-"), "-")
	if slug == "" {
		slug = "root"
	}
	if len(slug) > 48 {
		slug = slug[:48]
	}
	return slug + "_" + key + ".json"
}

// ---------------------------------------------------------------------------------------------
// Keys

// Key identifies a request by method, path, query and body. In a JSON body, the ignored fields
// are left out and key order does not matter, so a request matches its recording even when a
// client adds a request id or reorders fields.
func Key(method, path, query, contentType string, body []byte, ignore []string) string {
	h := sha256.New()
	fmt.Fprintf(h, "%s\n%s\n%s\n", strings.ToUpper(method), path, canonicalQuery(query))
	h.Write(CanonicalBody(contentType, body, ignore))
	return hex.EncodeToString(h.Sum(nil))[:16]
}

// CanonicalBody is the body as the key sees it.
func CanonicalBody(contentType string, body []byte, ignore []string) []byte {
	if !isJSON(contentType) && !looksLikeJSON(body) {
		return body
	}
	v, ok := decode(body)
	if !ok {
		return body
	}
	for _, field := range ignore {
		v = drop(v, strings.Split(field, "."))
	}
	out, err := json.Marshal(v) // map keys come out sorted
	if err != nil {
		return body
	}
	return out
}

func decode(body []byte) (any, bool) {
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, false
	}
	// A second value or trailing garbage makes it something other than one JSON document.
	if _, err := dec.Token(); err != io.EOF {
		return nil, false
	}
	return v, true
}

// drop removes a dotted field path such as "metadata.user_id". A "*" segment matches every key
// of an object or every item of an array, and a number matches one array item, as in
// "messages.0.content".
func drop(v any, path []string) any {
	if len(path) == 0 {
		return v
	}
	seg, rest := path[0], path[1:]
	switch t := v.(type) {
	case map[string]any:
		if len(rest) == 0 {
			if seg == "*" {
				return map[string]any{}
			}
			delete(t, seg)
			return t
		}
		for k, child := range t {
			if seg == "*" || seg == k {
				t[k] = drop(child, rest)
			}
		}
		return t
	case []any:
		if seg == "*" {
			if len(rest) == 0 {
				return []any{}
			}
			for i := range t {
				t[i] = drop(t[i], rest)
			}
			return t
		}
		i, err := strconv.Atoi(seg)
		if err != nil || i < 0 || i >= len(t) {
			return t
		}
		if len(rest) == 0 {
			return append(t[:i:i], t[i+1:]...)
		}
		t[i] = drop(t[i], rest)
		return t
	}
	return v
}

// canonicalQuery puts the parameters of a query string in order, so "b=2&a=1" and "a=1&b=2"
// match. Repeated parameters keep their relative order, since that can matter to a server.
func canonicalQuery(q string) string {
	if q == "" {
		return ""
	}
	values, err := url.ParseQuery(q)
	if err != nil {
		// Not a well-formed query; fall back to sorting the raw parts.
		parts := strings.Split(q, "&")
		sort.Strings(parts)
		return strings.Join(parts, "&")
	}
	return values.Encode()
}

func isJSON(contentType string) bool {
	mt, _, err := mime.ParseMediaType(contentType)
	if err != nil {
		return false
	}
	return mt == "application/json" || strings.HasSuffix(mt, "+json")
}

func looksLikeJSON(b []byte) bool {
	t := bytes.TrimSpace(b)
	return len(t) > 0 && (t[0] == '{' || t[0] == '[') && json.Valid(t)
}

// ---------------------------------------------------------------------------------------------
// Explaining misses

// Differences lists where two JSON request bodies differ, as paths like "messages[1].content",
// at most limit of them. It is how a miss in replay mode says what changed.
func Differences(a, b []byte, limit int) []string {
	va, okA := decode(a)
	vb, okB := decode(b)
	if !okA || !okB {
		if bytes.Equal(a, b) {
			return nil
		}
		return []string{"(body)"}
	}
	var out []string
	diff("", va, vb, &out, limit)
	return out
}

func diff(at string, a, b any, out *[]string, limit int) {
	if len(*out) >= limit {
		return
	}
	switch ta := a.(type) {
	case map[string]any:
		tb, ok := b.(map[string]any)
		if !ok {
			*out = append(*out, label(at))
			return
		}
		keys := map[string]bool{}
		for k := range ta {
			keys[k] = true
		}
		for k := range tb {
			keys[k] = true
		}
		for _, k := range sortedKeys(keys) {
			p := k
			if at != "" {
				p = at + "." + k
			}
			diff(p, ta[k], tb[k], out, limit)
		}
	case []any:
		tb, ok := b.([]any)
		if !ok {
			*out = append(*out, label(at))
			return
		}
		n := max(len(ta), len(tb))
		for i := 0; i < n; i++ {
			var x, y any
			if i < len(ta) {
				x = ta[i]
			}
			if i < len(tb) {
				y = tb[i]
			}
			diff(fmt.Sprintf("%s[%d]", at, i), x, y, out, limit)
		}
	default:
		ja, _ := json.Marshal(a)
		jb, _ := json.Marshal(b)
		if !bytes.Equal(ja, jb) {
			*out = append(*out, label(at))
		}
	}
}

func label(at string) string {
	if at == "" {
		return "(body)"
	}
	return at
}

func sortedKeys(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
