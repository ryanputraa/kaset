# Changelog

All notable changes to kaset are listed here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow
[Semantic Versioning](https://semver.org/).

## [Unreleased]

## [0.1.0] - 2026-12-16

The first release.

### Added

- `kaset run -- command` starts a recording proxy on a free local port, points
  `OPENAI_BASE_URL` (or any variable, with `-env`) at it, runs the command and exits with its
  exit code.
- `kaset serve` runs the proxy on a fixed address until Ctrl-C.
- Four modes: `auto` (the local default), `replay` (the default when `$CI` is set), `record`
  and `passthrough`.
- Recordings are readable JSON files, one per distinct request, with server-sent event streams
  stored event by event and replayed as streams.
- Matching by method, path, query string and body, with JSON compared as data and fields left
  out with `-ignore` or `$KASET_IGNORE` (`user`, `metadata.trace_id`, `messages.*.id`,
  `messages.0.content`). Changing the ignore list keeps existing recordings usable.
- A request made several times replays its answers in order; `-no-repeat` makes extra calls
  a miss.
- A miss in replay mode returns an OpenAI-style error naming the closest recording and the
  fields that differ, and fails the run even if the tests caught the error.
- Only `Content-Type` is kept from headers, so keys, cookies and account details never reach
  the recordings. `401`, `403`, `408`, `429` and `5xx` answers are not recorded unless
  `-record-errors` is set.
- `kaset ls`, `kaset show` and `kaset prune` to list, read and clean up recordings.
- Release binaries for Linux, macOS and Windows on amd64 and arm64.

[Unreleased]: https://github.com/ryanputraa/kaset/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/ryanputraa/kaset/releases/tag/v0.1.0
