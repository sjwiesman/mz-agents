"""Shared configuration for the live OpenAI examples."""

import os

from mz_workflows import Retry
from mz_workflows.agents import Call, Reply, Request
from mz_workflows.agents.openai import respond

MODEL = "gpt-4.1-mini"
OUTPUT_TOKENS = 256
VERSION = f"{MODEL}-{OUTPUT_TOKENS}"
RETRY = Retry(timeout_ms=30_000)


def api_key() -> str:
    key = os.getenv("OPENAI_API_KEY") or os.getenv("OPEN_AI")
    if not key:
        raise SystemExit("Set OPENAI_API_KEY and run with uv run --extra openai --env-file .env")
    return key


async def complete(request: Request) -> Reply:
    try:
        reply = await respond(request, model=MODEL, max_output_tokens=OUTPUT_TOKENS, api_key=api_key())
    except Exception as exc:
        # Provider messages can contain credentials or prompt data.
        print(f"OpenAI turn {request.turn} failed with {type(exc).__name__}.", flush=True)
        raise
    choice = f"tool {reply.answer.tool}" if isinstance(reply.answer, Call) else "final answer"
    print(f"OpenAI turn {request.turn} chose {choice} and used {reply.units} tokens.", flush=True)
    return reply
