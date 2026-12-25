package com.materialize.workflows;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Optional;
import java.util.SequencedMap;
import java.util.TreeMap;

/**
 * A model that works on a case with tools until it has an answer.
 *
 * {@snippet :
 * static final Agent<Order, Advice> ADVISOR = Agent.builder("advisor", Order.class, Advice.class)
 *         .model(MODEL)
 *         .instructions("Advise the shipping desk.")
 *         .tools(LOOK_UP, SUGGEST)
 *         .build();
 * }
 *
 * <p>Every turn and every tool call keeps its own result. A changed row then repeats only the calls that
 * read it and the turns after them.
 *
 * <p>A workflow lists it in {@link FunctionBuilder#agents} and runs it with {@link WorkflowContext#run}.
 *
 * <p>An agent {@linkplain #over over a view} needs no workflow. Each row starts a run, and the result of a
 * row is its {@link AgentRun}. Nothing can call such an agent.
 *
 * {@snippet :
 * static final Agent<Load, Plan> DISPATCHER = Agent.over("dispatcher", LOADS, Plan.class)
 *         .model(MODEL)
 *         .instructions("Hold one dock. If one is refused, try the next.")
 *         .tools(HOLD_DOCK)
 *         .maintains(RESERVE)
 *         .build();
 * }
 *
 * @param <C> the case that it works on, or the row that starts it
 * @param <O> the final answer
 */
public final class Agent<C, O> implements ReadSource {
    private final String name;
    private final Class<C> subject;
    private final Optional<View<C>> over;
    private final Class<O> output;
    private final ValueType subjectType;
    private final ValueType.Struct outputType;
    private final String outputSchema;
    private final Model model;
    private final String instructions;
    private final SequencedMap<String, Tool<?, ?>> tools;
    private final SequencedMap<String, Long> limits;
    private final Grants grants;

    private Agent(Builder<C, O> from) {
        name = from.name;
        subject = from.subject;
        over = from.over;
        output = from.output;
        subjectType = ValueType.of(this + ": case", subject);
        outputType = ValueType.row(this + ": output", output);
        outputSchema = ModelSchema.output(output, outputType);
        model = from.model;
        if (model == null) {
            throw new IllegalArgumentException(this + ": a model is required. Is a constant used before it is set?");
        }
        instructions = Checks.text(toString(), "the instructions", from.instructions);
        tools = Collections.unmodifiableSequencedMap(new LinkedHashMap<>(from.tools));
        limits = Collections.unmodifiableSequencedMap(new TreeMap<>(from.limits));
        grants = from.grants.build();
        if (over.isEmpty() && !(grants.actions().isEmpty() && grants.holds().isEmpty())) {
            throw new IllegalArgumentException(
                    this + ": list the actions of an agent with a case on whatever runs it");
        }
        var used = new TreeMap<String, Action<?, ?>>(Checks.CODE_POINTS);
        for (Tool<?, ?> tool : tools.values()) {
            for (Action<?, ?> action : tool.grants().actions()) {
                Checks.add(toString(), used, action);
                covers(tool, action, grants.actions(), "commits");
            }
            for (Action<?, ?> action : tool.grants().holds()) {
                Checks.add(toString(), used, action);
                covers(tool, action, grants.holds(), "maintains");
            }
        }
    }

    /** An agent over a view names every change that its tools can make. With a case its caller does. */
    private void covers(Tool<?, ?> tool, Action<?, ?> action, List<Action<?, ?>> listed, String list) {
        if (over.isPresent() && !listed.contains(action)) {
            throw new IllegalArgumentException(
                    this + ": it has " + tool + ", so it must list " + action + " in " + list + " too");
        }
    }

    /**
     * Starts a definition. A model and instructions are required.
     *
     * @param name the portable name, which no workflow or compute of the application shares
     * @param subject a public record or a scalar that the tools get
     * @param output a public record, which the model fills in. An {@link IllegalArgumentException} from its
     *     constructor rejects the answer, and the model reads the message and tries again
     * @param <C> the case that it works on
     * @param <O> the final answer
     * @return a builder
     */
    public static <C, O> Builder<C, O> builder(String name, Class<C> subject, Class<O> output) {
        return new Builder<>(name, subject, Optional.empty(), output);
    }

    /**
     * Starts the definition of an agent that runs for each row of a view. A model and instructions are
     * required, and each application binds {@link Application.AgentBinding#prompt}.
     *
     * @param name the portable name, which no workflow or compute of the application shares
     * @param over the view whose rows start it. The tools get the row
     * @param output a public record, which the model fills in, as in {@link #builder}
     * @param <C> the row that starts it
     * @param <O> the final answer
     * @return a builder
     * @throws IllegalArgumentException if the view is null
     */
    public static <C, O> Builder<C, O> over(String name, View<C> over, Class<O> output) {
        if (over == null) {
            throw new IllegalArgumentException(
                    "agent " + name + ": a view is required. Is a constant used before it is set?");
        }
        return new Builder<>(name, over.row(), Optional.of(over), output);
    }

    @Override
    public String name() {
        return name;
    }

    Class<C> subject() {
        return subject;
    }

    /** The view whose rows start it. An agent with a case has none. */
    Optional<View<C>> over() {
        return over;
    }

    Class<O> output() {
        return output;
    }

    ValueType subjectType() {
        return subjectType;
    }

    ValueType.Struct outputType() {
        return outputType;
    }

    String outputSchema() {
        return outputSchema;
    }

    Model model() {
        return model;
    }

    String instructions() {
        return instructions;
    }

    /** The tools by name, in the order in which the model gets them. */
    SequencedMap<String, Tool<?, ?>> tools() {
        return tools;
    }

    /** The limits that differ from the defaults of the core, by portable name. */
    SequencedMap<String, Long> limits() {
        return limits;
    }

    /** The changes that an agent over a view lists. With a case it has none, and the core derives them. */
    Grants grants() {
        return grants;
    }

    @Override
    public String toString() {
        return "agent " + name;
    }

    /**
     * Collects the options of an agent.
     *
     * @param <C> the case that it works on
     * @param <O> the final answer
     */
    public static final class Builder<C, O> {
        private final String name;
        private final Class<C> subject;
        private final Optional<View<C>> over;
        private final Class<O> output;
        private final Grants.Builder grants;
        private final LinkedHashMap<String, Tool<?, ?>> tools = new LinkedHashMap<>();
        private final TreeMap<String, Long> limits = new TreeMap<>();
        private Model model;
        private String instructions;

        private Builder(String name, Class<C> subject, Optional<View<C>> over, Class<O> output) {
            this.name = Checks.name("agent", name);
            this.subject = subject;
            this.over = over;
            this.output = output;
            this.grants = new Grants.Builder("agent " + name);
        }

        /**
         * Sets the model to ask.
         *
         * @param model the model
         * @return this builder
         */
        public Builder<C, O> model(Model model) {
            this.model = model;
            return this;
        }

        /**
         * Sets the instructions, which are the same for every case.
         *
         * @param instructions what the model has to do
         * @return this builder
         */
        public Builder<C, O> instructions(String instructions) {
            this.instructions = instructions;
            return this;
        }

        /**
         * Adds tools. Each application then binds {@link Application.AgentBinding#tool}. An agent without
         * tools only answers.
         *
         * @param tools what the model can call
         * @return this builder
         * @throws IllegalArgumentException if two tools have the same name
         */
        public Builder<C, O> tools(Tool<?, ?>... tools) {
            for (Tool<?, ?> tool : tools) {
                if (this.tools.putIfAbsent(tool.name(), tool) != null) {
                    throw new IllegalArgumentException("agent " + name + ": two tools have the name " + tool.name());
                }
            }
            return this;
        }

        /**
         * Lists the actions that the tools of an agent over a view can commit. An agent with a case has no
         * such list, because whatever runs it has one.
         *
         * @param actions every action in {@link FunctionBuilder#commits} of a tool
         * @return this builder
         */
        public Builder<C, O> commits(Action<?, ?>... actions) {
            grants.commits(actions);
            return this;
        }

        /**
         * Lists the actions that the tools of an agent over a view can hold. An agent with a case has no such
         * list, because whatever runs it has one.
         *
         * @param actions every action in {@link FunctionBuilder#maintains} of a tool
         * @return this builder
         * @throws IllegalArgumentException if an action cannot be undone
         */
        public Builder<C, O> maintains(Action<?, ?>... actions) {
            grants.maintains(actions);
            return this;
        }

        /**
         * Limits how often the model is asked. The run then stops with {@link StopReason#LIMIT}. The default
         * is 12.
         *
         * @param turns at least one
         * @return this builder
         */
        public Builder<C, O> maxTurns(long turns) {
            return limit("turns", turns, 1);
        }

        /**
         * Limits the number of tool calls. After that the model is told to answer. The default is 24.
         *
         * @param calls zero or more
         * @return this builder
         */
        public Builder<C, O> maxCalls(long calls) {
            return limit("calls", calls, 0);
        }

        /**
         * Limits how many targets a run can propose. The default is 4.
         *
         * @param proposals zero or more
         * @return this builder
         */
        public Builder<C, O> maxProposals(long proposals) {
            return limit("proposals", proposals, 0);
        }

        /**
         * Limits the size of one request, which grows with every turn. A larger one is not sent, and the run
         * stops with {@link StopReason#LIMIT}. The default is 262144.
         *
         * @param bytes at least one, counted in the canonical JSON of the request
         * @return this builder
         */
        public Builder<C, O> maxRequestBytes(long bytes) {
            return limit("request_bytes", bytes, 1);
        }

        /**
         * Checks the options.
         *
         * @return the definition, which later changes to this builder do not affect
         * @throws IllegalArgumentException if something is missing, a type has no portable form or an action
         *     is not listed
         */
        public Agent<C, O> build() {
            return new Agent<>(this);
        }

        private Builder<C, O> limit(String what, long value, long least) {
            if (value < least) {
                throw new IllegalArgumentException(
                        "agent " + name + ": the limit for " + what + " is at least " + least + ", not " + value);
            }
            limits.put(what, value);
            return this;
        }
    }
}
