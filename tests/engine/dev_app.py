"""An endpoint for `mz-agents dev` tests: one workflow whose cases echo their input."""

from mz_agents.sdk import Ctx, Endpoint, Workflow

echo = Workflow("dev_echo")


@echo.step
def answer(ctx: Ctx, inp: dict) -> dict:
    ctx.finish()
    return inp


ENDPOINT = Endpoint([echo], code_version="dev")
