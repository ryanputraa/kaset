# Python example

`test_agent.py` is a small pytest suite that calls a chat model through the official `openai` package.

```bash
pip install openai pytest

# Record once, with a real key:
OPENAI_API_KEY=... kaset run -- pytest examples/python

# Replay, offline and without a key:
kaset run -mode replay -- pytest examples/python
```

To try it with no account at all, start the stand-in model server in `fake_upstream.py` and point kaset at it:

```bash
python examples/python/fake_upstream.py 7399 &
OPENAI_API_KEY=unused kaset run -upstream http://127.0.0.1:7399/v1 -- pytest examples/python
kill %1
kaset run -mode replay -- pytest examples/python     # still passes with the server gone
```

The stand-in gives fixed answers that happen to pass both tests. The first run takes a moment per call; the replayed run does not.
