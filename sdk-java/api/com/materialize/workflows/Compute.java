package com.materialize.workflows;

/**
 * A part of a workflow that runs again on its own. If something it read changes, it runs again, and
 * its caller runs again only if the answer differs.
 *
 * {@snippet :
 * static final Compute<Order, Long> QUOTE =
 *         Compute.builder("quote", Order.class, Long.class).reads(RATES).build();
 * }
 *
 * <p>A function can reach only what its definition lists. A hold that a compute asks for ends once nothing
 * calls the compute any more.
 *
 * @param <I> the input
 * @param <O> the answer
 */
public final class Compute<I, O> implements Definition {
    private final String name;
    private final Class<I> input;
    private final Class<O> output;
    private final ValueType inputType;
    private final ValueType outputType;
    private final Grants grants;

    private Compute(String name, Class<I> input, Class<O> output, Grants grants) {
        this.name = name;
        this.input = input;
        this.output = output;
        this.inputType = ValueType.of(this + ": input", input);
        this.outputType = ValueType.of(this + ": output", output);
        this.grants = grants;
    }

    /**
     * Starts a definition.
     *
     * @param name the portable name, which no workflow of the application shares
     * @param input a public record or a scalar
     * @param output a public record or a scalar with only what the caller needs
     * @param <I> the input
     * @param <O> the answer
     * @return a builder
     */
    public static <I, O> FunctionBuilder<Compute<I, O>> builder(String name, Class<I> input, Class<O> output) {
        return new FunctionBuilder<>(
                "compute " + Checks.name("compute", name), grants -> new Compute<>(name, input, output, grants));
    }

    @Override
    public String name() {
        return name;
    }

    Class<I> input() {
        return input;
    }

    Class<O> output() {
        return output;
    }

    ValueType inputType() {
        return inputType;
    }

    ValueType outputType() {
        return outputType;
    }

    Grants grants() {
        return grants;
    }

    @Override
    public String toString() {
        return "compute " + name;
    }
}
