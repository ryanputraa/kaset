// Command reverb records the calls your code makes to a model API and replays them, so tests of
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

	"github.com/ryanputraa/reverb/internal/cassette"
	"github.com/ryanputraa/reverb/internal/proxy"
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

const usage = `reverb records the calls your code makes to a model API and replays them, so tests
run offline, for free, and get the same answer every time.

Usage:
  reverb run [flags] -- command [args...]   run a command with the proxy in front of it
  reverb serve [flags]                      run the proxy until Ctrl-C
  reverb ls [-dir DIR]                      list recordings
  reverb show [-dir DIR] NAME               print one recording, by key or file name prefix
  reverb prune [-dir DIR] [-dry-run]        delete recordings the last run did not use
  reverb version                            print the version

Modes (-mode, or $REVERB_MODE):
  auto         replay what is recorded, record what is not (default, except under CI)
  replay       never touch the network; a call with no recording fails (default when $CI is set)
  record       forward every call and record it again
  passthrough  forward and record nothing

Run "reverb run -h" or "reverb serve -h" for the proxy flags.
`

// usedFile lists the recordings the last run used, for prune.
const usedFile = ".reverb-used"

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
		fmt.Fprintln(stdout, "reverb", version)
		return 0
	case "help", "-h", "--help":
		fmt.Fprint(stdout, usage)
		return 0
	}
	fmt.Fprintf(stderr, "reverb: unknown command %q\n\n%s", args[0], usage)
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
	fs.StringVar(&f.dir, "dir", envOr("REVERB_DIR", ".reverb"), "where recordings are kept ($REVERB_DIR)")
	fs.StringVar(&f.mode, "mode", envOr("REVERB_MODE", defaultMode()), "auto, replay, record or passthrough ($REVERB_MODE; replay when $CI is set)")
	fs.StringVar(&f.upstream, "upstream", envOr("REVERB_UPSTREAM", "https://api.openai.com/v1"), "the real API's base URL ($REVERB_UPSTREAM)")
	for _, field := range strings.Split(os.Getenv("REVERB_IGNORE"), ",") {
		if field = strings.TrimSpace(field); field != "" {
			f.ignore = append(f.ignore, field)
		}
	}
	fs.Var(&f.ignore, "ignore", "JSON body `field` left out of matching, e.g. user, metadata.trace_id, messages.*.id\n"+
		"or messages.0.content (repeatable; adds to the comma-separated $REVERB_IGNORE)")
	fs.BoolVar(&f.recordErrors, "record-errors", false, "also record 401, 403, 408, 429 and 5xx answers")
	fs.BoolVar(&f.noRepeat, "no-repeat", false, "in replay mode, fail a call made more times than it was recorded")
	fs.DurationVar(&f.eventDelay, "event-delay", 0, "pause between replayed stream events, e.g. 30ms")
	fs.BoolVar(&f.quiet, "quiet", false, "log only misses, failures and answers that were not recorded")
}

func (f *proxyFlags) build(stderr io.Writer) (*proxy.Proxy, error) {
	mode, err := proxy.ParseMode(f.mode)
	if err != nil {
		return nil, err
	}
	up, err := url.Parse(f.upstream)
	if err != nil || (up.Scheme != "http" && up.Scheme != "https") || up.Host == "" {
		return nil, fmt.Errorf("upstream %q is not a URL like https://api.example.com/v1", f.upstream)
	}
	store, err := cassette.Open(f.dir, f.ignore...)
	if err != nil {
		return nil, err
	}
	// No overall timeout, since a long stream is normal; the client's own cancellation still
	// reaches the upstream request through its context.
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.ResponseHeaderTimeout = 10 * time.Minute
	return &proxy.Proxy{
		Store: store, Upstream: up, Mode: mode,
		RecordErrors: f.recordErrors, NoRepeat: f.noRepeat, EventDelay: f.eventDelay,
		Client: &http.Client{Transport: transport},
		Log:    stderr,
		Quiet:  f.quiet,
	}, nil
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
	fs := flag.NewFlagSet("reverb run", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var pf proxyFlags
	pf.register(fs)
	var envs stringList
	fs.Var(&envs, "env", "`NAME=VALUE` to set for the command, where {url} is the proxy's address\n(repeatable; default OPENAI_BASE_URL={url})")
	fs.Usage = func() {
		fmt.Fprint(stderr, `Usage: reverb run [flags] -- command [args...]

Starts the proxy on a free local port, runs the command with OPENAI_BASE_URL (and REVERB_URL)
pointing at it, and exits with the command's exit code. The run fails if any call had no
recording, even when the command passed.

Flags:
`)
		fs.PrintDefaults()
	}
	if err := fs.Parse(args); err != nil {
		return flagExit(err)
	}
	command := fs.Args()
	if len(command) == 0 {
		fmt.Fprintln(stderr, "reverb run: no command given; put it after --")
		return 2
	}
	p, err := pf.build(stderr)
	if err != nil {
		fmt.Fprintln(stderr, "reverb:", err)
		return 2
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		fmt.Fprintln(stderr, "reverb:", err)
		return 1
	}
	srv := &http.Server{Handler: p, ReadHeaderTimeout: 10 * time.Second}
	go func() { _ = srv.Serve(ln) }()
	addr := "http://" + ln.Addr().String()

	if len(envs) == 0 {
		envs = stringList{"OPENAI_BASE_URL={url}"}
	}
	env := append(os.Environ(), "REVERB_URL="+addr, "REVERB_MODE="+string(p.Mode))
	keySet := os.Getenv("OPENAI_API_KEY") != ""
	for _, e := range envs {
		name, value, ok := strings.Cut(e, "=")
		if !ok || name == "" {
			fmt.Fprintf(stderr, "reverb: -env %q is not NAME=VALUE\n", e)
			return 2
		}
		value = strings.ReplaceAll(value, "{url}", addr)
		env = append(env, name+"="+value)
		if name == "OPENAI_API_KEY" {
			keySet = value != ""
		}
	}
	if p.Mode == proxy.Replay && !keySet {
		// Client libraries refuse to start without a key, and replay needs no real one.
		env = append(env, "OPENAI_API_KEY=reverb-replay")
	}

	cmd := exec.Command(command[0], command[1:]...)
	cmd.Stdin, cmd.Stdout, cmd.Stderr, cmd.Env = os.Stdin, stdout, stderr, env
	if err := cmd.Start(); err != nil {
		fmt.Fprintln(stderr, "reverb:", err)
		return 127
	}
	// Ctrl-C already reaches the command through the terminal, so reverb only waits for it to
	// finish. SIGTERM, which comes from a process manager rather than a terminal, is passed on.
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, os.Interrupt, syscall.SIGTERM)
	go func() {
		for s := range signals {
			if s == syscall.SIGTERM {
				_ = cmd.Process.Signal(s)
			}
		}
	}()
	waitErr := cmd.Wait()
	signal.Stop(signals)
	close(signals)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(ctx)

	stats := p.Stats()
	if !pf.quiet || stats.Missed > 0 {
		fmt.Fprintf(stderr, "reverb: %s mode: %d replayed, %d recorded, %d forwarded, %d missed (recordings in %s)\n",
			p.Mode, stats.Replayed, stats.Recorded, stats.Forwarded, stats.Missed, pf.dir)
	}
	writeUsed(pf.dir, p.Store.Used(), p.Mode, stderr)

	code := exitCode(waitErr, stderr)
	if code == 0 && stats.Missed > 0 {
		fmt.Fprintln(stderr, "reverb: the command passed, but some calls had no recording; failing so CI notices")
		code = 1
	}
	return code
}

func cmdServe(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("reverb serve", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var pf proxyFlags
	pf.register(fs)
	listen := fs.String("listen", "127.0.0.1:8787", "address to listen on")
	fs.Usage = func() {
		fmt.Fprint(stderr, `Usage: reverb serve [flags]

Runs the proxy until Ctrl-C, for a notebook, a dev server or anything not started by reverb run.
Point your client's base URL at the address it prints.

Flags:
`)
		fs.PrintDefaults()
	}
	if err := fs.Parse(args); err != nil {
		return flagExit(err)
	}
	p, err := pf.build(stderr)
	if err != nil {
		fmt.Fprintln(stderr, "reverb:", err)
		return 2
	}
	ln, err := net.Listen("tcp", *listen)
	if err != nil {
		fmt.Fprintln(stderr, "reverb:", err)
		return 1
	}
	srv := &http.Server{Handler: p, ReadHeaderTimeout: 10 * time.Second}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	fmt.Fprintf(stdout, "reverb %s mode on http://%s, %s\nPoint your client's base URL there; Ctrl-C to stop.\n",
		p.Mode, ln.Addr(), destination(pf.upstream, p.Mode))
	go func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdown)
	}()
	if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
		fmt.Fprintln(stderr, "reverb:", err)
		return 1
	}
	s := p.Stats()
	fmt.Fprintf(stderr, "reverb: %d replayed, %d recorded, %d forwarded, %d missed\n", s.Replayed, s.Recorded, s.Forwarded, s.Missed)
	writeUsed(pf.dir, p.Store.Used(), p.Mode, stderr)
	return 0
}

// exitCode turns the command's result into reverb's exit code: the command's own code, or 128
// plus the signal number when a signal ended it, as a shell reports it.
func exitCode(waitErr error, stderr io.Writer) int {
	if waitErr == nil {
		return 0
	}
	var exit *exec.ExitError
	if !errors.As(waitErr, &exit) {
		fmt.Fprintln(stderr, "reverb:", waitErr)
		return 1
	}
	if code := exit.ExitCode(); code >= 0 {
		return code
	}
	if ws, ok := exit.Sys().(syscall.WaitStatus); ok && ws.Signaled() {
		return 128 + int(ws.Signal())
	}
	return 1
}

// destination says where calls go: nowhere in replay mode.
func destination(upstream string, mode proxy.Mode) string {
	if mode == proxy.Replay {
		return "answering from recordings only"
	}
	return "forwarding to " + upstream
}

// writeUsed records which recordings this run used, for prune. A run that used none leaves the
// previous list alone, so an empty run cannot make prune delete everything.
func writeUsed(dir string, used []string, mode proxy.Mode, stderr io.Writer) {
	if mode == proxy.Passthrough || len(used) == 0 {
		return
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return
	}
	if err := os.WriteFile(filepath.Join(dir, usedFile), []byte(strings.Join(used, "\n")+"\n"), 0o644); err != nil {
		fmt.Fprintln(stderr, "reverb: could not write", usedFile+":", err)
	}
}

// ---------------------------------------------------------------------------------------------

func cmdLs(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("reverb ls", flag.ContinueOnError)
	fs.SetOutput(stderr)
	dir := dirFlag(fs)
	fs.Usage = subUsage(fs, "reverb ls [-dir DIR]", "Lists every recording: file, method, path, the status of each answer, and when it was recorded.")
	if err := fs.Parse(args); err != nil {
		return flagExit(err)
	}
	store, err := cassette.Open(*dir)
	if err != nil {
		fmt.Fprintln(stderr, "reverb:", err)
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
	fs := flag.NewFlagSet("reverb show", flag.ContinueOnError)
	fs.SetOutput(stderr)
	dir := dirFlag(fs)
	fs.Usage = subUsage(fs, "reverb show [-dir DIR] NAME", "Prints one recording, the request and every answer, chosen by its key or file name,\nor any prefix of either that matches only one recording.")
	if err := fs.Parse(args); err != nil {
		return flagExit(err)
	}
	if fs.NArg() != 1 {
		fmt.Fprintln(stderr, "reverb show: give one file name or key prefix")
		return 2
	}
	store, err := cassette.Open(*dir)
	if err != nil {
		fmt.Fprintln(stderr, "reverb:", err)
		return 1
	}
	want := fs.Arg(0)
	var matches []*cassette.Cassette
	for _, c := range store.All() {
		name := filepath.Base(c.File())
		if name == want || c.Key == want {
			matches = []*cassette.Cassette{c}
			break
		}
		if strings.HasPrefix(c.Key, want) || strings.HasPrefix(name, want) {
			matches = append(matches, c)
		}
	}
	if len(matches) != 1 {
		fmt.Fprintf(stderr, "reverb show: %d recordings match %q in %s; give more of the key or file name\n", len(matches), want, *dir)
		return 1
	}
	c := matches[0]
	target := c.Request.Path
	if c.Request.Query != "" {
		target += "?" + c.Request.Query
	}
	fmt.Fprintf(stdout, "%s %s  (key %s, recorded %s)\n\n", c.Request.Method, target, c.Key, c.Recorded.Format(time.RFC3339))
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
	fs := flag.NewFlagSet("reverb prune", flag.ContinueOnError)
	fs.SetOutput(stderr)
	dir := dirFlag(fs)
	fs.Usage = subUsage(fs, "reverb prune [-dir DIR] [-dry-run]", "Deletes the recordings that the last reverb run or reverb serve did not use. Run your\nwhole test suite through reverb first: recordings used only by tests you skipped are deleted.")
	dry := fs.Bool("dry-run", false, "list what would be deleted")
	if err := fs.Parse(args); err != nil {
		return flagExit(err)
	}
	data, err := os.ReadFile(filepath.Join(*dir, usedFile))
	if err != nil {
		fmt.Fprintf(stderr, "reverb prune: no %s in %s; run your tests through reverb run first\n", usedFile, *dir)
		return 1
	}
	used := map[string]bool{}
	for _, k := range strings.Fields(string(data)) {
		used[k] = true
	}
	store, err := cassette.Open(*dir)
	if err != nil {
		fmt.Fprintln(stderr, "reverb:", err)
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
				fmt.Fprintln(stderr, "reverb:", err)
				return 1
			}
		}
		fmt.Fprintf(stdout, "%s %s\n", verb, filepath.Base(f))
	}
	fmt.Fprintf(stdout, "%s %d of %d recordings.\n", verb, len(stale), len(store.All()))
	return 0
}

// ---------------------------------------------------------------------------------------------

func dirFlag(fs *flag.FlagSet) *string {
	return fs.String("dir", envOr("REVERB_DIR", ".reverb"), "where recordings are kept ($REVERB_DIR)")
}

func subUsage(fs *flag.FlagSet, synopsis, about string) func() {
	return func() {
		fmt.Fprintf(fs.Output(), "Usage: %s\n\n%s\n\nFlags:\n", synopsis, about)
		fs.PrintDefaults()
	}
}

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
