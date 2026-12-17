package cassette

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestKeyIgnoresOrderAndFields(t *testing.T) {
	a := `{"model":"m","messages":[{"role":"user","content":"hi"}],"user":"u-1","metadata":{"run":"1","team":"x"}}`
	b := `{"metadata":{"team":"x","run":"2"},"user":"u-2","messages":[{"content":"hi","role":"user"}],"model":"m"}`
	ignore := []string{"user", "metadata.run"}
	ct := "application/json"
	if Key("POST", "/v1/chat", "", ct, []byte(a), ignore) != Key("post", "/v1/chat", "", ct, []byte(b), ignore) {
		t.Fatal("same request, different keys")
	}
	if Key("POST", "/v1/chat", "", ct, []byte(a), nil) == Key("POST", "/v1/chat", "", ct, []byte(b), nil) {
		t.Fatal("different user and metadata, same key, with nothing ignored")
	}
	if Key("GET", "/x", "b=2&a=1", "", nil, nil) != Key("GET", "/x", "a=1&b=2", "", nil, nil) {
		t.Fatal("query order changed the key")
	}
	if Key("POST", "/x", "", "text/plain", []byte("a"), nil) == Key("POST", "/x", "", "text/plain", []byte("b"), nil) {
		t.Fatal("different text bodies, same key")
	}
	// Big numbers survive as written rather than as floats.
	n1 := Key("POST", "/x", "", ct, []byte(`{"seed":12345678901234567890}`), nil)
	n2 := Key("POST", "/x", "", ct, []byte(`{"seed":12345678901234567891}`), nil)
	if n1 == n2 {
		t.Fatal("large numbers collapsed")
	}
}

func TestWildcardIgnore(t *testing.T) {
	ct := "application/json"
	a := `{"messages":[{"role":"user","content":"hi","id":"1"}]}`
	b := `{"messages":[{"role":"user","content":"hi","id":"2"}]}`
	if Key("POST", "/x", "", ct, []byte(a), []string{"messages.*.id"}) != Key("POST", "/x", "", ct, []byte(b), []string{"messages.*.id"}) {
		t.Fatal("wildcard did not drop ids")
	}
}

func TestBodyForms(t *testing.T) {
	j := NewBody([]byte("{\n  \"a\": 1\n}"), "application/json; charset=utf-8")
	if j.JSON == nil || string(j.Bytes()) != `{"a":1}` {
		t.Fatalf("json body: %+v", j)
	}
	txt := NewBody([]byte("hello"), "text/plain")
	if txt.Text == nil || string(txt.Bytes()) != "hello" {
		t.Fatalf("text body: %+v", txt)
	}
	bin := NewBody([]byte{0xff, 0x00, 0xfe}, "application/octet-stream")
	if bin.Base64 == "" || !reflect.DeepEqual(bin.Bytes(), []byte{0xff, 0x00, 0xfe}) {
		t.Fatalf("binary body: %+v", bin)
	}
	bad := NewBody([]byte("{not json"), "application/json")
	if bad.Text == nil {
		t.Fatalf("invalid JSON should be text: %+v", bad)
	}
	if NewBody(nil, "").Bytes() != nil {
		t.Fatal("empty body")
	}
}

func TestStoreSequencesAndReload(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "cassettes")
	s, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	req := Request{Method: "POST", Path: "/v1/chat/completions", Body: NewBody([]byte(`{"q":1}`), "application/json")}
	k1 := keyOf(s, req)
	for i := 1; i <= 3; i++ {
		if err := s.Record(k1, req, Response{Status: 200, Body: NewBody([]byte(`{"n":`+string(rune('0'+i))+`}`), "application/json")}); err != nil {
			t.Fatal(err)
		}
	}
	files, _ := os.ReadDir(dir)
	if len(files) != 1 || files[0].Name() != "chat-completions_"+k1+".json" {
		t.Fatalf("files: %v", files)
	}
	data, _ := os.ReadFile(filepath.Join(dir, files[0].Name()))
	if !strings.Contains(string(data), "\"json\": {\n") || strings.Contains(string(data), ".tmp") {
		t.Fatalf("file is not pretty JSON:\n%s", data)
	}

	again, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for range 4 {
		r, ok := again.Next(k1, true)
		if !ok {
			t.Fatal("miss")
		}
		got = append(got, string(r.Body.Bytes()))
	}
	if !reflect.DeepEqual(got, []string{`{"n":1}`, `{"n":2}`, `{"n":3}`, `{"n":3}`}) {
		t.Fatalf("sequence: %v", got)
	}
	if _, ok := again.Next(k1, false); ok {
		t.Fatal("no-repeat should miss once the sequence is used up")
	}
	if _, ok := again.Next("nope", true); ok {
		t.Fatal("unknown key replayed")
	}
	if !reflect.DeepEqual(again.Used(), []string{k1}) {
		t.Fatalf("used: %v", again.Used())
	}

	// Recording in a new run (record mode replays nothing first) replaces the old sequence.
	fresh, _ := Open(dir)
	if err := fresh.Record(k1, req, Response{Status: 201}); err != nil {
		t.Fatal(err)
	}
	third, _ := Open(dir)
	if c := third.All()[0]; len(c.Responses) != 1 || c.Responses[0].Status != 201 {
		t.Fatalf("after re-record: %+v", c.Responses)
	}
}

func TestAutoFillsTheEndOfASequence(t *testing.T) {
	dir := t.TempDir()
	s, _ := Open(dir)
	req := Request{Method: "POST", Path: "/x"}
	k := keyOf(s, req)
	mustRecord(t, s, k, req, Response{Status: 200})

	run2, _ := Open(dir)
	if _, ok := run2.Next(k, false); !ok {
		t.Fatal("first call should replay")
	}
	mustRecord(t, run2, k, req, Response{Status: 202}) // second call was new, so auto recorded it
	run3, _ := Open(dir)
	if c := run3.All()[0]; len(c.Responses) != 2 || c.Responses[1].Status != 202 {
		t.Fatalf("responses: %+v", c.Responses)
	}
}

func TestOpenRejectsForeignFiles(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, filepath.Join(dir, "package.json"), `{"name":"x"}`)
	if _, err := Open(dir); err == nil || !strings.Contains(err.Error(), "not a reverb cassette") {
		t.Fatalf("err = %v", err)
	}
	if s, err := Open(filepath.Join(dir, "missing")); err != nil || len(s.All()) != 0 {
		t.Fatalf("missing dir: %v", err)
	}
}

func TestDifferences(t *testing.T) {
	a := []byte(`{"model":"m","temperature":0,"messages":[{"role":"system","content":"be brief"},{"role":"user","content":"hi"}]}`)
	b := []byte(`{"model":"m","temperature":0.2,"messages":[{"role":"system","content":"be brief"},{"role":"user","content":"hello"},{"role":"user","content":"?"}]}`)
	got := Differences(a, b, 5)
	want := []string{"messages[1].content", "messages[2]", "temperature"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	if d := Differences(a, a, 5); d != nil {
		t.Fatalf("identical: %v", d)
	}
	if d := Differences([]byte("x"), []byte("y"), 5); !reflect.DeepEqual(d, []string{"(body)"}) {
		t.Fatalf("non-JSON: %v", d)
	}
}

func TestFileName(t *testing.T) {
	cases := map[string]string{
		"/v1/chat/completions": "chat-completions_k.json",
		"/v1/embeddings":       "embeddings_k.json",
		"/":                    "root_k.json",
		"/api/Generate":        "api-generate_k.json",
	}
	for path, want := range cases {
		if got := FileName(Request{Path: path}, "k"); got != want {
			t.Errorf("%s: %s", path, got)
		}
	}
}

func keyOf(s *Store, req Request) string {
	return s.Key(req.Method, req.Path, req.Query, req.Header["Content-Type"], req.Body.Bytes())
}

func mustRecord(t *testing.T, s *Store, key string, req Request, resp Response) {
	t.Helper()
	if err := s.Record(key, req, resp); err != nil {
		t.Fatal(err)
	}
}

func writeFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

const ct = "application/json"

// Regression: the decoder read only the first JSON value, so bodies that differed after it
// got the same key.
func TestKeySeesTrailingData(t *testing.T) {
	a := Key("POST", "/x", "", ct, []byte(`{"a":1} {"b":1}`), nil)
	b := Key("POST", "/x", "", ct, []byte(`{"a":1} {"b":2}`), nil)
	if a == b {
		t.Fatal("bodies that differ after the first JSON value got the same key")
	}
	if got := string(CanonicalBody(ct, []byte(`{"a":1}x`), nil)); got != `{"a":1}x` {
		t.Fatalf("trailing garbage should leave the body as is: %s", got)
	}
	if d := Differences([]byte(`{"a":1}x`), []byte(`{"a":1}y`), 5); !reflect.DeepEqual(d, []string{"(body)"}) {
		t.Fatalf("differences: %v", d)
	}
}

func TestKeyWithoutContentType(t *testing.T) {
	// A JSON body sent without a Content-Type is still compared as data.
	if Key("POST", "/x", "", "", []byte(`{"a":1,"b":2}`), nil) != Key("POST", "/x", "", "", []byte(`{ "b":2, "a":1 }`), nil) {
		t.Fatal("JSON without a content type was compared as bytes")
	}
	if Key("POST", "/x", "", "", nil, nil) != Key("POST", "/x", "", "", []byte{}, nil) {
		t.Fatal("nil and empty bodies differ")
	}
	if Key("POST", "/x", "", "", nil, nil) == Key("POST", "/y", "", "", nil, nil) {
		t.Fatal("path is not part of the key")
	}
}

// Regression: sorting the raw query parts reordered repeated parameters, which a server may
// read in order.
func TestCanonicalQuery(t *testing.T) {
	cases := []struct {
		a, b string
		same bool
	}{
		{"b=2&a=1", "a=1&b=2", true},
		{"a=1&a=2", "a=2&a=1", false},
		{"q=a+b", "q=a%20b", true},
		{"x=%zz&a=1", "a=1&x=%zz", true}, // malformed: falls back to sorting the raw parts
		{"", "", true},
		{"a=1", "", false},
	}
	for _, c := range cases {
		if got := canonicalQuery(c.a) == canonicalQuery(c.b); got != c.same {
			t.Errorf("%q vs %q: same=%v, want %v", c.a, c.b, got, c.same)
		}
	}
}

// Regression: "messages.*" did nothing on an array, and array items could not be named by
// index.
func TestIgnoreArrays(t *testing.T) {
	body := []byte(`{"messages":[{"role":"system","content":"today is Monday"},{"role":"user","content":"hi"}],"stop":["a","b"],"n":1}`)
	cases := map[string]string{
		"messages.0.content": `{"messages":[{"role":"system"},{"content":"hi","role":"user"}],"n":1,"stop":["a","b"]}`,
		"stop.*":             `{"messages":[{"content":"today is Monday","role":"system"},{"content":"hi","role":"user"}],"n":1,"stop":[]}`,
		"stop.1":             `{"messages":[{"content":"today is Monday","role":"system"},{"content":"hi","role":"user"}],"n":1,"stop":["a"]}`,
		"stop.7":             `{"messages":[{"content":"today is Monday","role":"system"},{"content":"hi","role":"user"}],"n":1,"stop":["a","b"]}`,
		"messages.x.role":    `{"messages":[{"content":"today is Monday","role":"system"},{"content":"hi","role":"user"}],"n":1,"stop":["a","b"]}`,
		"n.deeper":           `{"messages":[{"content":"today is Monday","role":"system"},{"content":"hi","role":"user"}],"n":1,"stop":["a","b"]}`,
		"*":                  `{}`,
	}
	for field, want := range cases {
		if got := string(CanonicalBody(ct, body, []string{field})); got != want {
			t.Errorf("ignore %q:\n got %s\nwant %s", field, got, want)
		}
	}
}

func TestBodyBytesOfHandEditedFiles(t *testing.T) {
	// A cassette edited by hand may hold JSON that no longer compacts; it is sent as written.
	b := Body{JSON: []byte(`{"a":`)}
	if string(b.Bytes()) != `{"a":` {
		t.Fatalf("got %q", b.Bytes())
	}
	if (Body{Base64: "!!"}).Bytes() != nil {
		t.Fatal("bad base64 should give no bytes")
	}
	empty := ""
	if got := (Body{Text: &empty}).Bytes(); got == nil || len(got) != 0 {
		t.Fatalf("empty text: %v", got)
	}
}

// Regression: json.MarshalIndent escaped <, > and & in recorded bodies, so model output with
// markup was hard to read in the file.
func TestFilesKeepMarkupReadable(t *testing.T) {
	dir := t.TempDir()
	s, _ := Open(dir)
	reply := `{"content":"<think>a & b</think>"}`
	req := Request{Method: "POST", Path: "/x"}
	k := keyOf(s, req)
	mustRecord(t, s, k, req, Response{Status: 200, Body: NewBody([]byte(reply), ct)})
	data, err := os.ReadFile(filepath.Join(dir, "x_"+k+".json"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), `"<think>a & b</think>"`) || !strings.HasSuffix(string(data), "}\n") {
		t.Fatalf("file:\n%s", data)
	}
	again, _ := Open(dir)
	if r, _ := again.Next(k, true); string(r.Body.Bytes()) != reply {
		t.Fatalf("replayed %s", r.Body.Bytes())
	}
}

func TestLenAndSamePath(t *testing.T) {
	s, _ := Open(t.TempDir())
	mustRecord(t, s, "b", Request{Method: "POST", Path: "/chat", Query: "v=2"}, Response{Status: 200})
	mustRecord(t, s, "b", Request{Method: "POST", Path: "/chat", Query: "v=2"}, Response{Status: 200})
	mustRecord(t, s, "a", Request{Method: "POST", Path: "/chat"}, Response{Status: 200})
	mustRecord(t, s, "c", Request{Method: "GET", Path: "/chat"}, Response{Status: 200})
	if s.Len("b") != 2 || s.Len("a") != 1 || s.Len("zzz") != 0 {
		t.Fatalf("len: %d %d %d", s.Len("b"), s.Len("a"), s.Len("zzz"))
	}
	got := s.SamePath("POST", "/chat")
	if len(got) != 2 || filepath.Base(got[0].File) != "chat_a.json" || got[1].Request.Query != "v=2" {
		t.Fatalf("same path: %+v", got)
	}
}

func TestOpenErrors(t *testing.T) {
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, "nested.json"), 0o755); err != nil {
		t.Fatal(err)
	}
	writeFile(t, filepath.Join(dir, "notes.txt"), "not a cassette")
	writeFile(t, filepath.Join(dir, ".reverb-used"), "k\n")
	if s, err := Open(dir); err != nil || len(s.All()) != 0 {
		t.Fatalf("other files should be skipped: %v", err)
	}

	writeFile(t, filepath.Join(dir, "broken.json"), `{"version":1,`)
	if _, err := Open(dir); err == nil || !strings.Contains(err.Error(), "broken.json") {
		t.Fatalf("broken file: %v", err)
	}

	file := filepath.Join(dir, "notes.txt")
	if _, err := Open(file); err == nil {
		t.Fatal("a file as the directory should fail")
	}
}

func TestRecordReportsWriteErrors(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "rec")
	s, err := Open(dir) // missing, so empty
	if err != nil {
		t.Fatal(err)
	}
	writeFile(t, dir, "") // now a file stands where the directory would go
	if err := s.Record("k", Request{Method: "GET", Path: "/"}, Response{Status: 200}); err == nil {
		t.Fatal("writing under a file should fail")
	}
}

func TestFileNameIsBounded(t *testing.T) {
	long := "/" + strings.Repeat("segment/", 20)
	name := FileName(Request{Path: long}, "k")
	if len(name) > 48+len("_k.json") || !strings.HasSuffix(name, "_k.json") {
		t.Fatalf("name: %s", name)
	}
}

func TestDifferencesInShape(t *testing.T) {
	cases := []struct {
		a, b string
		want []string
	}{
		{`{"a":{"b":1}}`, `{"a":[1]}`, []string{"a"}},
		{`{"a":[1]}`, `{"a":"x"}`, []string{"a"}},
		{`{"a":1}`, `[1]`, []string{"(body)"}},
		{`[1,2]`, `[1,3]`, []string{"[1]"}},
		{`{"a":1,"b":2,"c":3}`, `{"a":0,"b":0,"c":0}`, []string{"a", "b"}}, // capped at the limit
	}
	for _, c := range cases {
		if got := Differences([]byte(c.a), []byte(c.b), 2); !reflect.DeepEqual(got, c.want) {
			t.Errorf("%s vs %s: got %v, want %v", c.a, c.b, got, c.want)
		}
	}
}

// Regression: -ignore was applied only when hashing, so adding a field to the ignore list (the
// fix a miss suggests) orphaned every recording made before.
func TestChangingTheIgnoreListKeepsRecordings(t *testing.T) {
	dir := t.TempDir()
	s, _ := Open(dir)
	h := map[string]string{"Content-Type": ct}
	older := Request{Method: "POST", Path: "/chat", Header: h, Body: NewBody([]byte(`{"q":"hi","trace":"1"}`), ct)}
	newer := Request{Method: "POST", Path: "/chat", Header: h, Body: NewBody([]byte(`{"q":"hi","trace":"2"}`), ct)}
	mustRecord(t, s, keyOf(s, older), older, Response{Status: 200, DurationMS: 1})
	// Make the second recording clearly newer than the first.
	s.byKey[keyOf(s, older)].Recorded = time.Unix(0, 0).UTC()
	if err := s.write(s.byKey[keyOf(s, older)]); err != nil {
		t.Fatal(err)
	}
	mustRecord(t, s, keyOf(s, newer), newer, Response{Status: 200, DurationMS: 2})

	ignoring, err := Open(dir, "trace")
	if err != nil {
		t.Fatal(err)
	}
	probe := Request{Method: "POST", Path: "/chat", Header: h, Body: NewBody([]byte(`{"trace":"3","q":"hi"}`), ct)}
	k := keyOf(ignoring, probe)
	r, ok := ignoring.Next(k, true)
	if !ok || r.DurationMS != 2 {
		t.Fatalf("with trace ignored, the newest recording should answer: %v %+v", ok, r)
	}
	if len(ignoring.All()) != 2 {
		t.Fatal("the shadowed recording should still be listed")
	}
	// Used and re-recorded cassettes keep the key and file they were saved under.
	mustRecord(t, ignoring, k, probe, Response{Status: 201})
	files, _ := filepath.Glob(filepath.Join(dir, "*.json"))
	if len(files) != 2 {
		t.Fatalf("re-recording made a new file: %v", files)
	}
	if used := ignoring.Used(); len(used) != 1 || used[0] != keyOf(s, newer) {
		t.Fatalf("used: %v, want the file key %s", used, keyOf(s, newer))
	}
}

// Regression: a field set to null and a missing field compared equal, so a miss caused by
// "tools": null was explained as a different query string.
func TestDifferencesSeeNullAgainstMissing(t *testing.T) {
	cases := []struct {
		a, b string
		want []string
	}{
		{`{"a":1}`, `{"a":1,"tools":null}`, []string{"tools"}},
		{`{"a":1,"tools":null}`, `{"a":1}`, []string{"tools"}},
		{`{"a":[1]}`, `{"a":[1,null]}`, []string{"a[1]"}},
		{`{"a":null}`, `{"a":null}`, nil},
	}
	for _, c := range cases {
		if got := Differences([]byte(c.a), []byte(c.b), 5); !reflect.DeepEqual(got, c.want) {
			t.Errorf("%s vs %s: got %v, want %v", c.a, c.b, got, c.want)
		}
	}
}

// Regression: after a field was taken off the ignore list, a new request without that field
// got the key an older recording was saved under, and recording it overwrote that file.
func TestShorterIgnoreListDoesNotOverwriteRecordings(t *testing.T) {
	dir := t.TempDir()
	h := map[string]string{"Content-Type": ct}
	withUser := Request{Method: "POST", Path: "/chat", Header: h, Body: NewBody([]byte(`{"q":"hi","user":"u"}`), ct)}
	without := Request{Method: "POST", Path: "/chat", Header: h, Body: NewBody([]byte(`{"q":"hi"}`), ct)}

	ignoring, _ := Open(dir, "user")
	mustRecord(t, ignoring, keyOf(ignoring, withUser), withUser, Response{Status: 200})
	plain, _ := Open(dir)
	mustRecord(t, plain, keyOf(plain, without), without, Response{Status: 201})

	files, _ := filepath.Glob(filepath.Join(dir, "*.json"))
	if len(files) != 2 {
		t.Fatalf("files: %v", files)
	}
	again, _ := Open(dir)
	for req, status := range map[*Request]int{&withUser: 200, &without: 201} {
		if r, ok := again.Next(keyOf(again, *req), true); !ok || r.Status != status {
			t.Errorf("%s: replayed %v %d, want %d", req.Body.Bytes(), ok, r.Status, status)
		}
	}
	keys := map[string]bool{}
	for _, c := range again.All() {
		keys[c.Key] = true
	}
	if len(keys) != 2 {
		t.Fatalf("two recordings share a key, so prune cannot tell them apart: %v", keys)
	}
}
