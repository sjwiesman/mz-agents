package com.materialize.workflows;

/**
 * Gives each row of a view a result that follows every change.
 *
 * {@snippet :
 * static final Workflow<Order, String> SHIP =
 *         Workflow.builder("ship", ORDERS, String.class).calls(QUOTE).commits(BOOK).build();
 * }
 *
 * <p>A function can reach only what its definition lists.
 *
 * @param <I> the row that starts it
 * @param <O> the result
 */
public final class Workflow<I, O> implements ReadSource {
    private final String name;
    private final View<I> over;
    private final Class<O> output;
    private final ValueType outputType;
    private final Grants grants;

    private Workflow(String name, View<I> over, Class<O> output, Grants grants) {
        this.name = name;
        this.over = over;
        if (over == null) {
            throw new IllegalArgumentException(this + ": a view is required. Is a constant used before it is set?");
        }
        this.output = output;
        this.outputType = ValueType.of(this + ": output", output);
        this.grants = grants;
    }

    /**
     * Starts a definition.
     *
     * @param name the portable name, which no compute of the application shares
     * @param over the view whose rows start it. To read other rows of it, list it in reads too
     * @param output a public record or a scalar
     * @param <I> the row that starts it
     * @param <O> the result
     * @return a builder
     */
    public static <I, O> FunctionBuilder<Workflow<I, O>> builder(String name, View<I> over, Class<O> output) {
        return new FunctionBuilder<>(
                "workflow " + Checks.name("workflow", name), grants -> new Workflow<>(name, over, output, grants));
    }

    @Override
    public String name() {
        return name;
    }

    View<I> over() {
        return over;
    }

    Class<O> output() {
        return output;
    }

    ValueType outputType() {
        return outputType;
    }

    Grants grants() {
        return grants;
    }

    @Override
    public String toString() {
        return "workflow " + name;
    }
}
