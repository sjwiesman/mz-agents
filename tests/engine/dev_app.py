"""An app for `mz-workflows dev` tests: one workflow whose cases echo their input."""

from mz_workflows import App, Ctx, Workflow

echo = Workflow("dev_echo")


@echo.run
def answer(ctx: Ctx, inp: dict) -> object:
    return ctx.end(inp)


APP = App([echo], code_version="dev")
