# kaset

Record the calls your code makes to a model API once, then replay them in every test run after: offline, free, fast, and the same answer every time.

kaset (Indonesian for "cassette") is a small proxy that sits between your code and an OpenAI-compatible API. It works with any language and any client library, because it only changes the base URL. There is nothing to import.

```
$ kaset run -- pytest
kaset: record  POST /chat/completions  8b77e649907ce927  200
kaset: record  POST /chat/completions  afbcddd41da6a42a  200
2 passed in 4.81s
kaset: auto mode: 0 replayed, 2 recorded, 2 forwarded, 0 missed (recordings in .kaset)

$ kaset run -mode replay -- pytest        # no key, no network
2 passed in 0.49s
kaset: replay mode: 2 replayed, 0 recorded, 0 forwarded, 0 missed (recordings in .kaset)
```

## Why

Tests that call a real model are slow, cost money on every run, need a secret in CI, and can pass on Monday and fail on Tuesday with the same code. Mocking the client by hand means writing fake responses that drift from what the API really returns. kaset records the real responses, streams included, and plays them back.

## Install

```bash
go install github.com/ryanputraa/kaset/cmd/kaset@latest
```

Or build from a clone with `go build ./cmd/kaset`. It is one binary with no dependencies; Go 1.24 or newer to build.

## Use it

```bash
kaset run -- pytest                  # or: npm test, go test ./..., python agent.py
```

`kaset run` starts the proxy on a free local port, sets `OPENAI_BASE_URL` to it for the command, and runs the command. The official OpenAI libraries for Python and JavaScript read that variable, so most code needs no change. For other clients or variable names, use `-env`:

```bash
kaset run -env LLM_BASE_URL={url} -- npm test
kaset run -upstream http://localhost:11434/v1 -- python agent.py   # a local model server
```

Commit the `.kaset` folder. In CI, set nothing: when `$CI` is set, kaset defaults to replay mode, and a call with no recording fails the run.

### Modes

| Mode | What happens | Default |
| --- | --- | --- |
| `auto` | Replays what is recorded, forwards and records what is not | locally |
| `replay` | Never touches the network; a call with no recording gets an error | when `$CI` is set |
| `record` | Forwards every call and records it again | |
| `passthrough` | Forwards and records nothing | |

Set the mode with `-mode` or `$KASET_MODE`.

### When a call has no recording

In replay mode the call gets a `404` with an error your client library will show, and kaset says what changed compared with the closest recording:

```
kaset: MISS    POST /chat/completions  47f99c3ba8aacb00
        kaset has no recording for POST /chat/completions (key 47f99c3ba8aacb00). The closest
        recording (.kaset/chat-completions_41f528bca7052616.json) differs in: messages[0].content.
```

If the change was on purpose, record again with `-mode record`. If a field changes on every run, such as a request id or a timestamp in `metadata`, leave it out of matching with `-ignore`:

```bash
kaset run -ignore user -ignore metadata.trace_id -ignore 'messages.*.id' -- pytest
```

kaset also fails the run when there was a miss, even if your tests caught the error, so CI does not pass by accident.

## How matching works

A request is matched by its method, path, query string and body. JSON bodies are compared as data, so key order and spacing do not matter. Each distinct request is stored in its own file, named after the path and a short hash, such as `.kaset/chat-completions_8b77e649907ce927.json`:

```json
{
  "version": 1,
  "key": "8b77e649907ce927",
  "recorded": "2026-12-12T18:02:11Z",
  "request": {
    "method": "POST",
    "path": "/chat/completions",
    "headers": { "Content-Type": "application/json" },
    "body": { "json": { "model": "small", "messages": [{ "role": "user", "content": "Selamat pagi" }] } }
  },
  "responses": [
    {
      "status": 200,
      "headers": { "Content-Type": "application/json" },
      "body": { "json": { "choices": [{ "message": { "role": "assistant", "content": "Good morning" } }] } },
      "duration_ms": 812
    }
  ]
}
```

The files are meant to be read and reviewed in pull requests. When the same request is made several times in one run, each answer is kept in order and replayed in order; once they run out, the last one repeats (`-no-repeat` turns that into a miss).

Streams (`text/event-stream`) are passed through to your code as they arrive while recording, stored one event per entry, and replayed event by event. `-event-delay 30ms` slows replay down if you want to watch streaming code work.

### What is never written to disk

Only the `Content-Type` header is kept, from requests and from responses. API keys, `Authorization` headers, cookies, request ids and rate-limit headers never reach the recordings, so they are safe to commit. Answers that look temporary, `429` and `5xx`, are passed to your code but not recorded unless you add `-record-errors`.

## Other commands

```bash
kaset serve -listen 127.0.0.1:8787   # a long-running proxy, for a notebook or a dev server
kaset ls                             # every recording: file, request, statuses, date
kaset show 8b77                      # one recording, by key or file name prefix
kaset prune -dry-run                 # recordings the last run did not use
kaset prune                          # delete them
```

Every command takes `-dir` (or `$KASET_DIR`) for a recordings folder other than `.kaset`, and `kaset run -h` lists the rest of the flags.

## Example

[examples/python](examples/python) has a pytest suite and a stand-in model server, so you can watch a record and replay cycle without an account.

## GitHub Actions

```yaml
- uses: actions/setup-go@v5
  with:
    go-version: stable
- run: go install github.com/ryanputraa/kaset/cmd/kaset@latest
- run: kaset run -- pytest     # replay mode, because CI is set
```

## Development

```bash
go test -race ./...
go vet ./...
```

The tests start local servers in place of a model API, and the command tests run the test binary itself as the program under test, so nothing needs the network.

## License

MIT
