"""The demo's deterministic model, importable for `mz-agents run --model`:

    mz-agents run ... --model 'default@fake-1=examples.assistant.fake:backend'
"""

from examples.assistant.demo import answer
from mz_agents.runtime.models import FakeModel

backend = FakeModel(answer)
