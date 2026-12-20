"""Bounded live experiment with a portable tape of labels. No external tools or raw responses."""

import hashlib
import json
import os
from pathlib import Path

MODEL = "gpt-5.4-mini"
HERE = Path(__file__).parent
TAPE = HERE / "labels.json"


class Tape:
    def __init__(self, live=False, path=TAPE, cap=110):
        self.path = path
        self.cap = cap
        self.calls = []
        self.live = live
        self.entries = {} if live and not path.exists() else json.loads(path.read_text())
        if live:
            from openai import AsyncOpenAI

            key = os.getenv("OPENAI_API_KEY") or os.getenv("OPEN_AI")
            if not key:
                raise ValueError("Missing OPENAI_API_KEY or OPEN_AI")
            self.client = AsyncOpenAI(api_key=key, max_retries=0, timeout=30, base_url="https://api.openai.com/v1")

    async def __call__(self, role, instructions, request, schema):
        payload = json.dumps(request, sort_keys=True, ensure_ascii=False)
        key = hashlib.sha256(
            json.dumps([MODEL, role, instructions, payload, schema.model_json_schema()], sort_keys=True).encode()
        ).hexdigest()
        self.calls.append((role, key))
        if key not in self.entries:
            if not self.live:
                raise ValueError(f"No recorded answer for {role} {key[:10]}")
            if len(self.entries) >= self.cap:
                raise ValueError("Call budget exceeded")
            from openai import OpenAIError

            try:
                response = await self.client.responses.parse(
                    model=MODEL,
                    store=False,
                    reasoning={"effort": "none"},
                    instructions=instructions,
                    input=payload,
                    text_format=schema,
                    max_output_tokens=160,
                )
            except (OpenAIError, ValueError) as err:
                # Avoid logging credentials, request headers or provider-supplied exception text.
                raise RuntimeError(
                    f"OpenAI request failed ({type(err).__name__}, {getattr(err, 'status_code', None)})"
                ) from None
            answer = response.output_parsed
            if response.status != "completed" or answer is None or response.usage is None:
                raise ValueError("No complete structured response")
            self.entries[key] = dict(
                role=role,
                model=response.model,
                input=response.usage.input_tokens,
                output=response.usage.output_tokens,
                answer=answer.model_dump(mode="json"),
            )
            self.path.write_text(json.dumps(self.entries, indent=2, sort_keys=True) + "\n")
        return schema.model_validate(self.entries[key]["answer"], strict=True).decision
