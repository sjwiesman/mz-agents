"""Keep the application scenarios ready for each supported DDIR feature."""

import pytest

from mz_workflows.ddir.bridge import UnsupportedWorkflow, validate


@pytest.fixture(autouse=True)
def supported(request):
    demo = request.node.callspec.params["demo"] if hasattr(request.node, "callspec") else request.module.demo
    app = demo.app if hasattr(demo, "app") else demo.trading.app
    try:
        validate(app)
    except UnsupportedWorkflow as exc:
        pytest.skip(str(exc))
