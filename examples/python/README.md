# Python example

`test_agent.py` is a small pytest suite that calls a chat model through the official `openai` package. Run these from this folder.

```bash
pip install openai pytest

# Record once, with a real key:
OPENAI_API_KEY=sk-... reverb run -- pytest -q

# Replay, offline and without a key:
reverb run -mode replay -- pytest -q
```

To try it with no account at all, start the stand-in model server in `fake_upstream.py` and point Reverb at it:

```bash
python fake_upstream.py 7399 &
OPENAI_API_KEY=unused reverb run -upstream http://127.0.0.1:7399/v1 -- pytest -q
kill %1
reverb run -mode replay -- pytest -q     # still passes with the server gone
```

The stand-in gives fixed answers that pass both tests, and waits a moment before each one, so the replayed run is visibly faster. Set `MODEL` to change the model the tests ask for; with a recording made for another model, replay mode reports a miss that names the `model` field.
