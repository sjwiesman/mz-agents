package com.materialize.workflows;

/**
 * Steps that run one after the other, each on the state that the one before returned.
 *
 * {@snippet :
 * static final Loop<Long, Order> PACK = Loop.builder("pack", Long.class, Order.class).build();
 * }
 *
 * <p>Every step keeps its own result. If something that a step read changes, that step runs again, and
 * later ones only if their state differs. A plain Java loop in a handler starts over each time.
 *
 * <p>A workflow, a compute, a tool or another loop lists it in {@code loops} and runs it with
 * {@link WorkflowContext#loop}.
 *
 * @param <S> the state
 * @param <I> the input, which is the same for every step
 */
public final class Loop<S, I> implements Definition {
    private final String name;
    private final Class<S> state;
    private final Class<I> input;
    private final ValueType stateType;
    private final ValueType inputType;
    private final Grants grants;

    private Loop(String name, Class<S> state, Class<I> input, Grants grants) {
        this.name = name;
        this.state = state;
        this.input = input;
        this.stateType = ValueType.of(this + ": state", state);
        this.inputType = ValueType.of(this + ": input", input);
        this.grants = grants;
    }

    /**
     * Starts a definition.
     *
     * @param name the portable name, which no workflow or compute of the application shares
     * @param state a public record or a scalar with only what the next step needs
     * @param input a public record or a scalar
     * @param <S> the state
     * @param <I> the input
     * @return a builder
     */
    public static <S, I> FunctionBuilder<Loop<S, I>> builder(String name, Class<S> state, Class<I> input) {
        return new FunctionBuilder<>(
                "loop " + Checks.name("loop", name), grants -> new Loop<>(name, state, input, grants));
    }

    @Override
    public String name() {
        return name;
    }

    Class<S> state() {
        return state;
    }

    Class<I> input() {
        return input;
    }

    ValueType stateType() {
        return stateType;
    }

    ValueType inputType() {
        return inputType;
    }

    Grants grants() {
        return grants;
    }

    @Override
    public String toString() {
        return "loop " + name;
    }
}
