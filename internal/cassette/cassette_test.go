package cassette

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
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
	for i := 1; i <= 3; i++ {
		if err := s.Record("k1", req, Response{Status: 200, Body: NewBody([]byte(`{"n":`+string(rune('0'+i))+`}`), "application/json")}); err != nil {
			t.Fatal(err)
		}
	}
	files, _ := os.ReadDir(dir)
	if len(files) != 1 || files[0].Name() != "chat-completions_k1.json" {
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
		r, ok := again.Next("k1", true)
		if !ok {
			t.Fatal("miss")
		}
		got = append(got, string(r.Body.Bytes()))
	}
	if !reflect.DeepEqual(got, []string{`{"n":1}`, `{"n":2}`, `{"n":3}`, `{"n":3}`}) {
		t.Fatalf("sequence: %v", got)
	}
	if _, ok := again.Next("k1", false); ok {
		t.Fatal("no-repeat should miss once the sequence is used up")
	}
	if _, ok := again.Next("nope", true); ok {
		t.Fatal("unknown key replayed")
	}
	if !reflect.DeepEqual(again.Used(), []string{"k1"}) {
		t.Fatalf("used: %v", again.Used())
	}

	// Recording in a new run (record mode replays nothing first) replaces the old sequence.
	fresh, _ := Open(dir)
	fresh.Record("k1", req, Response{Status: 201})
	third, _ := Open(dir)
	if c := third.All()[0]; len(c.Responses) != 1 || c.Responses[0].Status != 201 {
		t.Fatalf("after re-record: %+v", c.Responses)
	}
}

func TestAutoFillsTheEndOfASequence(t *testing.T) {
	dir := t.TempDir()
	s, _ := Open(dir)
	req := Request{Method: "POST", Path: "/x"}
	s.Record("k", req, Response{Status: 200})

	run2, _ := Open(dir)
	if _, ok := run2.Next("k", false); !ok {
		t.Fatal("first call should replay")
	}
	run2.Record("k", req, Response{Status: 202}) // second call was new, so auto recorded it
	run3, _ := Open(dir)
	if c := run3.All()[0]; len(c.Responses) != 2 || c.Responses[1].Status != 202 {
		t.Fatalf("responses: %+v", c.Responses)
	}
}

func TestOpenRejectsForeignFiles(t *testing.T) {
	dir := t.TempDir()
	os.WriteFile(filepath.Join(dir, "package.json"), []byte(`{"name":"x"}`), 0o644)
	if _, err := Open(dir); err == nil || !strings.Contains(err.Error(), "not a kaset cassette") {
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
