package com.materialize.workflows;

import java.util.Optional;

/**
 * Something that the model of an {@link Agent} can call.
 *
 * {@snippet :
 * static final Tool<Zone, Rate> LOOK_UP = Tool.builder(
 *                 "look_up", "Look up the price of a box in a zone.", Zone.class, Rate.class)
 *         .reads(RATES)
 *         .build();
 * }
 *
 * <p>The model reads the {@link Description} of each argument. It can leave out an argument with a
 * {@link DefaultJson}, and the handler then gets the default.
 *
 * <p>While a tool runs, it can reach only what it lists, whatever the other tools of the agent have. If an
 * observable has no answer, the model hears why.
 *
 * <p>One run of the agent can commit or hold each key once. The same request again gets the first answer. If
 * the model can try several targets, put its choice in the key.
 *
 * @param <A> the arguments that the model writes
 * @param <R> the result
 */
public final class Tool<A, R> {
    /** What the core adds to the description of a tool that proposes. The model has to see the same text. */
    private static final String PROPOSAL = "\n\nThis proposes a change for review. It does not carry it out.";

    private final String name;
    private final String description;
    private final Class<A> arguments;
    private final Class<R> result;
    private final ValueType.Struct argumentsType;
    private final ValueType resultType;
    private final String parameters;
    private final Grants grants;
    private final Optional<Action<R, ?>> proposes;

    private Tool(
            String name,
            String description,
            Class<A> arguments,
            Class<R> result,
            Grants grants,
            Optional<Action<R, ?>> proposes) {
        this.name = name;
        this.description = Checks.text(toString(), "the description", description);
        this.arguments = arguments;
        this.result = result;
        if (!(ValueType.of(this + ": arguments", arguments) instanceof ValueType.Struct struct)) {
            throw new IllegalArgumentException(this + ": the arguments are a record");
        }
        this.argumentsType = struct;
        this.resultType = ValueType.of(this + ": result", result);
        this.parameters = ModelSchema.parameters(arguments, argumentsType);
        this.grants = grants;
        this.proposes = proposes;
    }

    /**
     * Starts the definition of a tool that runs.
     *
     * @param name the name that the model uses
     * @param description tells the model when to use it
     * @param arguments a public record, which can be empty. The model sees its portable names
     * @param result a public record or a scalar
     * @param <A> the arguments
     * @param <R> the result
     * @return a builder
     */
    public static <A, R> FunctionBuilder<Tool<A, R>> builder(
            String name, String description, Class<A> arguments, Class<R> result) {
        return new FunctionBuilder<>(
                "tool " + Checks.name("tool", name),
                grants -> new Tool<>(name, description, arguments, result, grants, Optional.empty()));
    }

    /**
     * Defines a tool that only proposes a target. Nothing happens until the workflow that ran the agent
     * takes the target from {@link AgentRun.Answered#proposed} and commits it.
     *
     * @param name the name that the model uses
     * @param description tells the model when to use it
     * @param arguments a public record. The model sees its portable names
     * @param action the action to propose. Its handler returns the target
     * @param <A> the arguments
     * @param <T> the target
     * @return the tool
     */
    public static <A, T> Tool<A, T> proposing(
            String name, String description, Class<A> arguments, Action<T, ?> action) {
        var nothing = new Grants.Builder("tool " + Checks.name("tool", name)).build();
        return new Tool<>(name, description, arguments, action.target(), nothing, Optional.of(action));
    }

    /**
     * The name that the model uses.
     *
     * @return the name
     */
    public String name() {
        return name;
    }

    String description() {
        return description;
    }

    Class<A> arguments() {
        return arguments;
    }

    Class<R> result() {
        return result;
    }

    ValueType.Struct argumentsType() {
        return argumentsType;
    }

    ValueType resultType() {
        return resultType;
    }

    Grants grants() {
        return grants;
    }

    Optional<Action<R, ?>> proposes() {
        return proposes;
    }

    /** What the model gets to see. */
    String spec() {
        return Json.object(
                "description", Json.quote(proposes.isPresent() ? description + PROPOSAL : description),
                "name", Json.quote(name),
                "parameters", parameters);
    }

    @Override
    public String toString() {
        return "tool " + name;
    }
}
