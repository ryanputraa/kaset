"""A pytest suite that calls a model, made fast and repeatable with Reverb.

First run (records, needs a key and the network):
    reverb run -- pytest examples/python

Every run after that, and in CI (no key, no network):
    reverb run -mode replay -- pytest examples/python
"""

import os

import pytest
from openai import OpenAI

MODEL = os.environ.get("MODEL", "gpt-4o-mini")


@pytest.fixture(scope="module")
def client():
    # reverb run sets OPENAI_BASE_URL, so the client talks to the proxy without code changes.
    return OpenAI()


def test_translation_keeps_the_greeting(client):
    reply = client.chat.completions.create(
        model=MODEL,
        temperature=0,
        messages=[
            {"role": "system", "content": "Translate the user's text to English. Reply with the translation only."},
            {"role": "user", "content": "Selamat pagi"},
        ],
    )
    assert "morning" in reply.choices[0].message.content.lower()


def test_streaming_reply_is_not_empty(client):
    stream = client.chat.completions.create(
        model=MODEL,
        stream=True,
        messages=[{"role": "user", "content": "Name one island in Indonesia. One word."}],
    )
    text = "".join(chunk.choices[0].delta.content or "" for chunk in stream if chunk.choices)
    assert text.strip()
