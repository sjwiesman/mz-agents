"""Small applications for the mz-workflows-sdk command. Each application module has its App as `app`.

    uv run --locked mz-workflows-sdk build examples.embedded.holds --out holds.pb
    uv run --locked mz-workflows-sdk serve examples.embedded.holds --connect ws://127.0.0.1:8888/connect

The Java and TypeScript SDKs declare advice, holds, pricing, reminders, returns and shipping too. Every
language builds the same artifact, so its workers can share the jobs of one application.
"""
