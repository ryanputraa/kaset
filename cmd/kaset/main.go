// Command kaset records the calls your code makes to a model API and replays them, so tests of
// agents and prompts run offline, for free, and give the same answer every time.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime/debug"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/ryanputraa/kaset/internal/cassette"
	"github.com/ryanputraa/kaset/internal/proxy"
)

var version = "dev"

func init() {
	if version != "dev" {
		return
	}
	if info, ok := debug.ReadBuildInfo(); ok && info.Main.Version != "" && info.Main.Version != "(devel)" {
		version = info.Main.Version
	}
}

const usage = `kaset records the calls your code makes to a model API and replays them.

Usage:
  kaset run [flags] -- command [args...]   run a command with the proxy in front of it
  kaset serve [flags]                      run the proxy until Ctrl-C
  kaset ls [-dir DIR]                      list recordings
  kaset show [-dir DIR] NAME               print one recording
  kaset prune [-dir DIR] [-dry-run]        delete recordings the last run did not use

Modes (-mode, or $KASET_MODE):
  auto         replay what is recorded, record what is not (default, except under CI)
  replay       never touch the network; a call with no recording fails (default when $CI is set)
  record       forward every call and record it again
  passthrough  forward and record nothing

Run "kaset run -h" for the proxy flags.
`

// usedFile lists the recordings the last run used, for prune.
const usedFile = ".kaset-used"

func main() {
	os.Exit(Main(os.Args[1:], os.Stdout, os.Stderr))
}

// Main runs the command and returns its exit code; it is separate from main for tests.
func Main(args []string, stdout, stderr io.Writer) int {
	// The command's output and the proxy's log arrive from different goroutines.
	// A real terminal or file is passed through as is, so the command keeps seeing a terminal.
	stdout, stderr = syncIfNeeded(stdout), syncIfNeeded(stderr)
	if len(args) == 0 {
		fmt.Fprint(stderr, usage)
		return 2
	}
	switch args[0] {
	case "run":
		return cmdRun(args[1:], stdout, stderr)
	case "serve":
		return cmdServe(args[1:], stdout, stderr)
	case "ls":
		return cmdLs(args[1:], stdout, stderr)
	case "show":
		return cmdShow(args[1:], stdout, stderr)
	case "prune":
		return cmdPrune(args[1:], stdout, stderr)
	case "version", "-version", "--version":
		fmt.Fprintln(stdout, "kaset", version)
		return 0
	case "help", "-h", "--help":
		fmt.Fprint(stdout, usage)
		return 0
	}
	fmt.Fprintf(stderr, "kaset: unknown command %q\n\n%s", args[0], usage)
	return 2
}

type stringList []string

func (s *stringList) String() string     { return strings.Join(*s, ", ") }
func (s *stringList) Set(v string) error { *s = append(*s, v); return nil }

// proxyFlags are shared by run and serve.
type proxyFlags struct {
	dir, mode, upstream string
	ignore              stringList
	recordErrors        bool
	noRepeat            bool
	eventDelay          time.Duration
	quiet               bool
}

func (f *proxyFlags) register(fs *flag.FlagSet) {
	fs.StringVar(&f.dir, "dir", envOr("KASET_DIR", ".kaset"), "where recordings are kept ($KASET_DIR)")
	fs.StringVar(&f.mode, "mode", envOr("KASET_MODE", defaultMode()), "auto, replay, record or passthrough ($KASET_MODE)")
	fs.StringVar(&f.upstream, "upstream", envOr("KASET_UPSTREAM", "https://api.openai.com/v1"), "the real API base URL ($KASET_UPSTREAM)")
	fs.Var(&f.ignore, "ignore", `JSON body field left out of matching, e.g. "user" or "metadata.trace_id" (repeatable)`)
	fs.BoolVar(&f.recordErrors, "record-errors", false, "also record 5xx and 429 answers")
	fs.BoolVar(&f.noRepeat, "no-repeat", false, "in replay mode, fail a call made more times than it was recorded")
	fs.DurationVar(&f.eventDelay, "event-delay", 0, "pause between replayed stream events, e.g. 30ms")
	fs.BoolVar(&f.quiet, "quiet", false, "log only misses and errors")
}

func (f *proxyFlags) build(stderr io.Writer) (*proxy.Proxy, error) {
	mode, err := proxy.ParseMode(f.mode)
	if err != nil {
		return nil, err
	}
	up, err := url.Parse(f.upstream)
	if err != nil || up.Scheme == "" || up.Host == "" {
		return nil, fmt.Errorf("upstream %q is not a URL like https://api.example.com/v1", f.upstream)
	}
	store, err := cassette.Open(f.dir)
	if err != nil {
		return nil, err
	}
	p := &proxy.Proxy{
		Store: store, Upstream: up, Mode: mode, Ignore: f.ignore,
		RecordErrors: f.recordErrors, NoRepeat: f.noRepeat, EventDelay: f.eventDelay,
		Client: &http.Client{Timeout: 10 * time.Minute},
		Log:    stderr,
	}
	if f.quiet {
		p.Log = &missesOnly{w: stderr}
	}
	return p, nil
}

func defaultMode() string {
	if os.Getenv("CI") != "" {
		return "replay"
	}
	return "auto"
}

func envOr(name, fallback string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return fallback
}

// ---------------------------------------------------------------------------------------------

func cmdRun(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("kaset run", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var pf proxyFlags
	pf.register(fs)
	var envs stringList
	fs.Var(&envs, "env", `NAME=VALUE for the command, where {url} is the proxy address (repeatable; default OPENAI_BASE_URL={url})`)
	fs.Usage = func() {
		fmt.Fprint(stderr, "Usage: kaset run [flags] -- command [args...]\n\nFlags:\n")
		fs.PrintDefaults()
	}
	if err := fs.Parse(args); err != nil {
		return flagExit(err)
	}
	command := fs.Args()
	if len(command) == 0 {
		fmt.Fprintln(stderr, "kaset run: no command given; put it after --")
		return 2
	}
	p, err := pf.build(stderr)
	if err != nil {
		fmt.Fprintln(stderr, "kaset:", err)
		return 2
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		fmt.Fprintln(stderr, "kaset:", err)
		return 1
	}
	srv := &http.Server{Handler: p, ReadHeaderTimeout: 10 * time.Second}
	go func() { _ = srv.Serve(ln) }()
	addr := "http://" + ln.Addr().String()

	if len(envs) == 0 {
		envs = stringList{"OPENAI_BASE_URL={url}"}
	}
	env := append(os.Environ(), "KASET_URL="+addr, "KASET_MODE="+string(p.Mode))
	for _, e := range envs {
		name, value, ok := strings.Cut(e, "=")
		if !ok || name == "" {
			fmt.Fprintf(stderr, "kaset: -env %q is not NAME=VALUE\n", e)
			return 2
		}
		env = append(env, name+"="+strings.ReplaceAll(value, "{url}", addr))
	}
	if p.Mode == proxy.Replay && os.Getenv("OPENAI_API_KEY") == "" {
		// Client libraries refuse to start without a key, and replay needs no real one.
		env = append(env, "OPENAI_API_KEY=kaset-replay")
	}

	cmd := exec.Command(command[0], command[1:]...)
	cmd.Stdin, cmd.Stdout, cmd.Stderr, cmd.Env = os.Stdin, stdout, stderr, env
	if err := cmd.Start(); err != nil {
		fmt.Fprintln(stderr, "kaset:", err)
		return 127
	}
	// Ctrl-C already reaches the command through the terminal, so kaset only waits for it to
	// finish. SIGTERM, which comes from a process manager rather than a terminal, is passed on.
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, os.Interrupt, syscall.SIGTERM)
	defer signal.Stop(signals)
	go func() {
		for s := range signals {
			if s == syscall.SIGTERM {
				_ = cmd.Process.Signal(s)
			}
		}
	}()
	waitErr := cmd.Wait()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(ctx)

	stats := p.Stats()
	if !pf.quiet || stats.Missed > 0 {
		fmt.Fprintf(stderr, "kaset: %s mode: %d replayed, %d recorded, %d forwarded, %d missed (recordings in %s)\n",
			p.Mode, stats.Replayed, stats.Recorded, stats.Forwarded, stats.Missed, pf.dir)
	}
	writeUsed(pf.dir, p.Store.Used(), p.Mode, stderr)

	code := 0
	if waitErr != nil {
		var exit *exec.ExitError
		if errors.As(waitErr, &exit) {
			code = exit.ExitCode()
			if code < 0 {
				code = 1
			}
		} else {
			fmt.Fprintln(stderr, "kaset:", waitErr)
			code = 1
		}
	}
	if code == 0 && stats.Missed > 0 {
		fmt.Fprintln(stderr, "kaset: the command passed, but some calls had no recording; failing so CI notices")
		code = 1
	}
	return code
}

func cmdServe(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("kaset serve", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var pf proxyFlags
	pf.register(fs)
	listen := fs.String("listen", "127.0.0.1:8787", "address to listen on")
	if err := fs.Parse(args); err != nil {
		return flagExit(err)
	}
	p, err := pf.build(stderr)
	if err != nil {
		fmt.Fprintln(stderr, "kaset:", err)
		return 2
	}
	ln, err := net.Listen("tcp", *listen)
	if err != nil {
		fmt.Fprintln(stderr, "kaset:", err)
		return 1
	}
	fmt.Fprintf(stdout, "kaset %s mode on http://%s, forwarding to %s\nPoint your client's base URL there; Ctrl-C to stop.\n",
		p.Mode, ln.Addr(), pf.upstream)
	srv := &http.Server{Handler: p, ReadHeaderTimeout: 10 * time.Second}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdown)
	}()
	if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
		fmt.Fprintln(stderr, "kaset:", err)
		return 1
	}
	s := p.Stats()
	fmt.Fprintf(stderr, "kaset: %d replayed, %d recorded, %d forwarded, %d missed\n", s.Replayed, s.Recorded, s.Forwarded, s.Missed)
	writeUsed(pf.dir, p.Store.Used(), p.Mode, stderr)
	return 0
}

func writeUsed(dir string, used []string, mode proxy.Mode, stderr io.Writer) {
	if mode == proxy.Passthrough || len(used) == 0 {
		return
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return
	}
	if err := os.WriteFile(filepath.Join(dir, usedFile), []byte(strings.Join(used, "\n")+"\n"), 0o644); err != nil {
		fmt.Fprintln(stderr, "kaset: could not write", usedFile+":", err)
	}
}

// ---------------------------------------------------------------------------------------------

func cmdLs(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("kaset ls", flag.ContinueOnError)
	fs.SetOutput(stderr)
	dir := fs.String("dir", envOr("KASET_DIR", ".kaset"), "where recordings are kept")
	if err := fs.Parse(args); err != nil {
		return flagExit(err)
	}
	store, err := cassette.Open(*dir)
	if err != nil {
		fmt.Fprintln(stderr, "kaset:", err)
		return 1
	}
	all := store.All()
	if len(all) == 0 {
		fmt.Fprintf(stdout, "No recordings in %s yet.\n", *dir)
		return 0
	}
	for _, c := range all {
		status := make([]string, len(c.Responses))
		for i, r := range c.Responses {
			status[i] = fmt.Sprint(r.Status)
			if len(r.Events) > 0 {
				status[i] += " stream"
			}
		}
		fmt.Fprintf(stdout, "%-44s %-6s %-28s %-16s %s\n", filepath.Base(c.File()), c.Request.Method,
			c.Request.Path, strings.Join(status, ","), c.Recorded.Format("2006-01-02 15:04"))
	}
	return 0
}

func cmdShow(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("kaset show", flag.ContinueOnError)
	fs.SetOutput(stderr)
	dir := fs.String("dir", envOr("KASET_DIR", ".kaset"), "where recordings are kept")
	if err := fs.Parse(args); err != nil {
		return flagExit(err)
	}
	if fs.NArg() != 1 {
		fmt.Fprintln(stderr, "kaset show: give one file name or key prefix")
		return 2
	}
	store, err := cassette.Open(*dir)
	if err != nil {
		fmt.Fprintln(stderr, "kaset:", err)
		return 1
	}
	want := fs.Arg(0)
	var matches []*cassette.Cassette
	for _, c := range store.All() {
		name := filepath.Base(c.File())
		if name == want || strings.HasPrefix(c.Key, want) || strings.HasPrefix(name, want) {
			matches = append(matches, c)
		}
	}
	if len(matches) != 1 {
		fmt.Fprintf(stderr, "kaset show: %d recordings match %q\n", len(matches), want)
		return 1
	}
	c := matches[0]
	fmt.Fprintf(stdout, "%s %s  (key %s, recorded %s)\n\n", c.Request.Method, c.Request.Path, c.Key, c.Recorded.Format(time.RFC3339))
	fmt.Fprintf(stdout, "request:\n%s\n", indent(pretty(c.Request.Body.Bytes())))
	for i, r := range c.Responses {
		fmt.Fprintf(stdout, "\nresponse %d of %d: %d, %dms\n", i+1, len(c.Responses), r.Status, r.DurationMS)
		if len(r.Events) > 0 {
			fmt.Fprintln(stdout, indent(strings.Join(r.Events, "\n")))
		} else {
			fmt.Fprintln(stdout, indent(pretty(r.Body.Bytes())))
		}
	}
	return 0
}

func cmdPrune(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("kaset prune", flag.ContinueOnError)
	fs.SetOutput(stderr)
	dir := fs.String("dir", envOr("KASET_DIR", ".kaset"), "where recordings are kept")
	dry := fs.Bool("dry-run", false, "list what would be deleted")
	if err := fs.Parse(args); err != nil {
		return flagExit(err)
	}
	data, err := os.ReadFile(filepath.Join(*dir, usedFile))
	if err != nil {
		fmt.Fprintf(stderr, "kaset prune: no %s in %s; run your tests through kaset run first\n", usedFile, *dir)
		return 1
	}
	used := map[string]bool{}
	for _, k := range strings.Fields(string(data)) {
		used[k] = true
	}
	store, err := cassette.Open(*dir)
	if err != nil {
		fmt.Fprintln(stderr, "kaset:", err)
		return 1
	}
	var stale []string
	for _, c := range store.All() {
		if !used[c.Key] {
			stale = append(stale, c.File())
		}
	}
	sort.Strings(stale)
	verb := "Deleted"
	if *dry {
		verb = "Would delete"
	}
	for _, f := range stale {
		if !*dry {
			if err := os.Remove(f); err != nil {
				fmt.Fprintln(stderr, "kaset:", err)
				return 1
			}
		}
		fmt.Fprintf(stdout, "%s %s\n", verb, filepath.Base(f))
	}
	fmt.Fprintf(stdout, "%s %d of %d recordings.\n", verb, len(stale), len(store.All()))
	return 0
}

// ---------------------------------------------------------------------------------------------

func flagExit(err error) int {
	if errors.Is(err, flag.ErrHelp) {
		return 0
	}
	return 2
}

func pretty(b []byte) string {
	var v any
	if err := jsonUnmarshal(b, &v); err == nil {
		if out, err := jsonIndent(v); err == nil {
			return string(out)
		}
	}
	if len(b) == 0 {
		return "(empty)"
	}
	return string(b)
}

func indent(s string) string {
	return "  " + strings.ReplaceAll(s, "\n", "\n  ")
}

func syncIfNeeded(w io.Writer) io.Writer {
	if _, ok := w.(*os.File); ok {
		return w
	}
	return &syncWriter{w: w}
}

type syncWriter struct {
	mu sync.Mutex
	w  io.Writer
}

func (s *syncWriter) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.w.Write(p)
}

// missesOnly passes on log lines about misses and failures and drops the routine ones.
type missesOnly struct{ w io.Writer }

func (m *missesOnly) Write(p []byte) (int, error) {
	s := string(p)
	if strings.HasPrefix(s, "kaset: replay") || strings.HasPrefix(s, "kaset: record") || strings.HasPrefix(s, "kaset: forward") {
		return len(p), nil
	}
	return m.w.Write(p)
}
