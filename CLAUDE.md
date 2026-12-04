# mz-workflows

## Designing the user-facing SDK

We value a small number of primitives that compose well.

- Prefer a new use of an existing primitive over a new primitive. Add one only when something cannot be said with what is there.
- A primitive does one thing, and behaves the same wherever it is used. No flags that only acknowledge a behaviour, and no parameter that changes nothing at runtime.
- Safe behaviour is the default. With no extra arguments, nothing is sent, undone or widened that the author did not ask for, and a failure leaves standing what the case last decided. The less safe behaviour is opt-in, by an explicit argument or by code the author writes. Do not buy a smaller surface by making the unsafe path the default.
- An opt-in that gives a model or a caller more reach (choosing which object to act on, seeing an error's text) is a real argument, not an acknowledgment flag. A flag is an acknowledgment only when the behaviour would be the same without it.
- Put the safe default in the primitive, so that hand-written code gets it too, not only in the abstraction above it.
- Higher-level abstractions are welcome when they are built on the primitives: they add convenience, not new behaviour. A user should be able to drop down a level and write the same thing by hand. `mz_workflows.agents` (`Maintain`, `Commit`, `run_agent`) over `ctx.maintain`, `ctx.commit` and recorded tool calls is the model.
- If a higher-level abstraction is awkward to build, fix the primitive underneath rather than adding a special case on top.
