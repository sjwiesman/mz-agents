# mz-agents

## Designing the user-facing SDK

We value a small number of primitives that compose well.

- Prefer a new use of an existing primitive over a new primitive. Add one only when something cannot be said with what is there.
- A primitive does one thing, and behaves the same wherever it is used. No flags that only acknowledge a behaviour, and no parameter that changes nothing at runtime.
- Higher-level abstractions are welcome when they are built on the primitives: they add convenience, not new behaviour. A user should be able to drop down a level and write the same thing by hand. `mz_agents.agent` (`Maintain`, `Commit`, `run_agent`) over `ctx.maintain`, `ctx.commit` and recorded tool calls is the model.
- If a higher-level abstraction is awkward to build, fix the primitive underneath rather than adding a special case on top.
