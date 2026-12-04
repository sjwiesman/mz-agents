"""An endpoint for `mz-workflows dev` tests: one workflow whose cases echo their input."""

from mz_workflows import Ctx, Endpoint, Workflow

echo = Workflow("dev_echo")


@echo.run
def answer(ctx: Ctx, inp: dict) -> object:
    return ctx.end(inp)


ENDPOINT = Endpoint([echo], code_version="dev")
