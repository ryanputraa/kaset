# Reverb

[![ci](https://github.com/ryanputraa/reverb/actions/workflows/ci.yml/badge.svg)](https://github.com/ryanputraa/reverb/actions/workflows/ci.yml)

**Record your code's calls to an OpenAI-compatible API once, then replay them in every test run: offline, free, fast, and the same answer every time.**

Reverb is a small proxy that sits between your code and the model API. Like the echo it is named after, it replays what it recorded. It works with any language and any client library, because all it changes is the base URL. There is nothing to import.

## Why

Tests that call a real model are slow, cost money on every run, need an API key in CI, and can pass on Monday and fail on Tuesday with the same code. Mocking the client by hand avoids that, but the fake responses you write drift from what the API really returns, and streaming responses are tedious to fake at all.

Reverb records the real responses, streams included, as JSON files you commit next to your tests. After that, your tests run against the recordings, and when a request changes, Reverb tells you which field changed instead of quietly calling the API.

## Install

```bash
go install github.com/ryanputraa/reverb/cmd/reverb@latest
```

That needs Go 1.24 or newer. Prebuilt binaries for Linux, macOS and Windows (amd64 and arm64) are attached to each [release](https://github.com/ryanputraa/reverb/releases). Reverb is one static binary with no dependencies.

## Quick start

This uses the example in [examples/python](examples/python): a pytest suite that calls a chat model through the official `openai` package, and a small stand-in server, so you need no account or key.

```bash
git clone https://github.com/ryanputraa/reverb && cd reverb/examples/python
pip install openai pytest
python fake_upstream.py 7399 &          # the stand-in for the real API
```

Run the tests through Reverb. Nothing is recorded yet, so both calls go to the server and are recorded:

```
$ OPENAI_API_KEY=unused reverb run -upstream http://127.0.0.1:7399/v1 -- pytest -q
reverb: record  POST /chat/completions  8b77e649907ce927  200
.reverb: record  POST /chat/completions  afbcddd41da6a42a  200
.                                                                       [100%]
2 passed in 1.14s
reverb: auto mode: 0 replayed, 2 recorded, 2 forwarded, 0 missed (recordings in .reverb)
```

Stop the server and run them again in replay mode. No network and no key; the second answer is a stream, replayed event by event:

```
$ kill %1
$ reverb run -mode replay -- pytest -q
reverb: replay  POST /chat/completions  8b77e649907ce927
.reverb: replay  POST /chat/completions  afbcddd41da6a42a
.                                                                       [100%]
2 passed in 0.54s
reverb: replay mode: 2 replayed, 0 recorded, 0 forwarded, 0 missed (recordings in .reverb)
```

Change the request, here by asking for another model, and Reverb says what no longer matches. The client gets a `404` carrying the same message, and the run fails:

```
$ MODEL=gpt-4o reverb run -mode replay -- pytest -q
reverb: MISS    POST /chat/completions  6b073af28e52b8da
        reverb has no recording for POST /chat/completions (key 6b073af28e52b8da). The closest recording (.reverb/chat-completions_8b77e649907ce927.json) differs in: model. If the change is expected, record again with -mode record; if a field changes on every run, leave it out of matching with -ignore.
...
2 failed in 0.66s
reverb: replay mode: 0 replayed, 0 recorded, 0 forwarded, 2 missed (recordings in .reverb)
```

The recordings are plain files to read, review and commit:

```
$ reverb ls
chat-completions_8b77e649907ce927.json       POST   /chat/completions            200              2026-12-16 19:35
chat-completions_afbcddd41da6a42a.json       POST   /chat/completions            200 stream       2026-12-16 19:35
$ reverb show 8b77
POST /chat/completions  (key 8b77e649907ce927, recorded 2026-12-16T19:35:48Z)

request:
  {
    "messages": [
      {
        "content": "Translate the user's text to English. Reply with the translation only.",
...
```

## Use it with your own code

```bash
OPENAI_API_KEY=sk-... reverb run -- pytest     # or: npm test, go test ./..., python agent.py
```

`reverb run` starts the proxy on a free local port, sets `OPENAI_BASE_URL` to it for the command, runs the command, and exits with the command's exit code. The official OpenAI libraries for Python and JavaScript read that variable, so most code needs no change. For a client that reads another variable, or another server, use `-env` and `-upstream`:

```bash
reverb run -env LLM_BASE_URL={url} -- npm test
reverb run -upstream http://localhost:11434/v1 -- python agent.py   # a local OpenAI-compatible server
```

Commit the `.reverb` folder. In CI, set nothing: when `$CI` is set, Reverb defaults to replay mode, and any call with no recording fails the run, even if your tests caught the error.

For a notebook, a dev server or anything Reverb does not start itself, run the proxy on a fixed address and point the client's base URL at it:

```
$ reverb serve -listen 127.0.0.1:8787
reverb auto mode on http://127.0.0.1:8787, forwarding to https://api.openai.com/v1
Point your client's base URL there; Ctrl-C to stop.
```

### Modes

| Mode | What happens | Default |
| --- | --- | --- |
| `auto` | Replays what is recorded; forwards and records what is not | locally |
| `replay` | Never touches the network; a call with no recording gets a `404` and fails the run | when `$CI` is set |
| `record` | Forwards every call and records it again, replacing what was there | |
| `passthrough` | Forwards every call and records nothing | |

Set the mode with `-mode` or `$REVERB_MODE`.

## How matching works

A request is matched by its method, path, query string and body.

- JSON bodies are compared as data, so key order and spacing do not matter. Numbers are compared as written, so a large `seed` is never rounded.
- Query parameters may come in any order; repeated parameters keep theirs.
- Other bodies are compared byte for byte.
- Fields named with `-ignore` (or the comma-separated `$REVERB_IGNORE`) are left out. A field is a dotted path: `user`, `metadata.trace_id`, `messages.*.id` (`*` is every key or item), or `messages.0.content` (a number is one array item). Recordings are matched with the current list, so adding a field later does not orphan what you already recorded.

```bash
reverb run -ignore user -ignore metadata.trace_id -ignore 'messages.*.id' -- pytest
```

Each distinct request is stored in its own file, named after the path and a short hash of the request, such as `.reverb/chat-completions_8b77e649907ce927.json`:

```json
{
  "version": 1,
  "key": "8b77e649907ce927",
  "recorded": "2026-12-16T19:35:48Z",
  "request": {
    "method": "POST",
    "path": "/chat/completions",
    "headers": { "Content-Type": "application/json" },
    "body": { "json": { "messages": [ ... ], "model": "gpt-4o-mini", "temperature": 0 } }
  },
  "responses": [
    {
      "status": 200,
      "headers": { "Content-Type": "application/json" },
      "body": { "json": { "id": "chatcmpl-demo", "choices": [ ... ], "usage": { ... } } },
      "duration_ms": 301
    }
  ]
}
```

When the same request is made several times in one run, each answer is kept and replayed in order. Once they run out, the last one repeats; `-no-repeat` makes that a miss instead.

Streams (`text/event-stream`) reach your code as they arrive while recording, are stored one event per entry in `"events"`, and are replayed event by event. `-event-delay 30ms` slows replay down if you want to watch streaming code work.

### What is written to disk

Only the `Content-Type` header is kept, from requests and from responses. API keys, `Authorization` headers, cookies, organization and request ids, and rate-limit headers never reach the recordings. Bodies are kept as they are: the prompts you send and the answers you get are the point of a recording, so keep secrets out of prompts you record.

Some answers say more about the moment or your setup than about the request: `401`, `403`, `408`, `429` and `5xx`. They are passed to your code but not recorded, so a run without a key or during an outage does not replay that failure forever. `-record-errors` records them anyway, for testing your error handling.

If the server compresses its answer with gzip, Reverb unpacks it before recording, so the file stays readable and replays to any client.

## Reference

| Flag | Environment | Default | What it does |
| --- | --- | --- | --- |
| `-mode` | `REVERB_MODE` | `auto`, or `replay` when `CI` is set | See [Modes](#modes) |
| `-dir` | `REVERB_DIR` | `.reverb` | Where recordings are kept |
| `-upstream` | `REVERB_UPSTREAM` | `https://api.openai.com/v1` | The real API's base URL. A query on it, such as `?api-version=...`, is kept |
| `-ignore` | `REVERB_IGNORE` | | JSON body fields left out of matching; repeatable, and adds to the comma-separated variable |
| `-env` | | `OPENAI_BASE_URL={url}` | `NAME=VALUE` set for the command, where `{url}` is the proxy's address; repeatable, and replaces the default (`run` only) |
| `-listen` | | `127.0.0.1:8787` | Address to listen on (`serve` only) |
| `-record-errors` | | off | Also record `401`, `403`, `408`, `429` and `5xx` |
| `-no-repeat` | | off | In replay mode, fail a call made more times than it was recorded |
| `-event-delay` | | `0` | Pause between replayed stream events |
| `-quiet` | | off | Log only misses, failures and answers that were not recorded |

`reverb run` also sets `REVERB_URL` (the proxy's address) and `REVERB_MODE` for the command, and in replay mode it sets `OPENAI_API_KEY=reverb-replay` when no key is set, because client libraries refuse to start without one.

Other commands:

```bash
reverb ls                  # every recording: file, method, path, statuses, date
reverb show 8b77           # one recording, by key or file name prefix
reverb prune -dry-run      # recordings the last run did not use
reverb prune               # delete them
reverb version
```

Every command takes `-dir`, and `-h` describes the rest.

## CI

With the `.reverb` folder committed, CI needs no API key. In GitHub Actions:

```yaml
- uses: actions/setup-go@v5
  with:
    go-version: stable
- run: go install github.com/ryanputraa/reverb/cmd/reverb@latest
- run: reverb run -- pytest     # replay mode, because CI is set
```

A call with no recording fails the job with the miss explained in the log. Record it locally (`reverb run -- pytest` in auto mode, or `-mode record` to refresh everything), review the new files, and commit them.

## FAQ and limitations

**Does it work with my client library?** If the library lets you set the base URL, by variable or by argument, yes. Reverb is an ordinary HTTP server on `127.0.0.1`; it does not intercept HTTPS traffic aimed at the real host.

**Which APIs?** Anything that speaks HTTP with JSON or server-sent events behind a base URL: OpenAI, and the many servers and gateways that offer an OpenAI-compatible endpoint. WebSocket APIs, such as realtime voice, are not supported.

**A request changes on every run.** Leave the changing field out with `-ignore`. If the change is inside a prompt (today's date in a system message, say), have your code take that value from the test instead.

**File uploads never match in replay.** Multipart bodies carry a random boundary, and Reverb compares non-JSON bodies byte for byte. Use a fixed boundary in tests, or keep uploads out of the replayed tests.

**Can tests run in parallel?** Yes. One proxy serves every process the command starts. Identical requests made at the same time are recorded in the order they arrive and replayed in that order.

**`prune` deleted recordings I still need.** `prune` deletes everything the *last* run did not use, so run the whole suite through Reverb before pruning, not a single test. `-dry-run` shows the list first.

**Is timing replayed?** No. Replay is as fast as the disk; `duration_ms` is kept for reference, and `-event-delay` adds a pause between stream events.

**How is this different from VCR-style libraries?** Libraries such as vcrpy, pytest-recording, go-vcr or Polly.js record inside one language's HTTP client and need test code to set them up; Reverb sits outside the process, so one tool and one file format serve every language and client, at the cost of needing a configurable base URL.

## Development

```bash
go test -race ./...
go vet ./...
golangci-lint run
```

The tests start local servers in place of a model API, and the command tests run the test binary itself as the program under test, so nothing needs the network. `scripts/build-release.sh v0.1.0` builds the release archives into `dist/`; the [release workflow](.github/workflows/release.yml) runs it when a `v*` tag is pushed.

## License

[MIT](LICENSE)
