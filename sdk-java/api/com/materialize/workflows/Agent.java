package com.materialize.workflows;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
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
 * <p>A workflow lists it in {@link Workflow.Builder#agents} and runs it with {@link WorkflowContext#run}.
 *
 * @param <C> the case that it works on
 * @param <O> the final answer
 */
public final class Agent<C, O> implements Definition {
    private final String name;
    private final Class<C> subject;
    private final Class<O> output;
    private final ValueType subjectType;
    private final ValueType.Struct outputType;
    private final Model model;
    private final String instructions;
    private final SequencedMap<String, Tool<?, ?>> tools;
    private final SequencedMap<String, Long> limits;
    private final List<Action<?, ?>> actions;

    private Agent(Builder<C, O> from) {
        name = from.name;
        subject = from.subject;
        output = from.output;
        subjectType = ValueType.of(this + ": case", subject);
        outputType = ValueType.row(this + ": output", output);
        model = from.model;
        if (model == null) {
            throw new IllegalArgumentException(this + ": a model is required. Is a constant used before it is set?");
        }
        instructions = Checks.text(toString(), "the instructions", from.instructions);
        tools = Collections.unmodifiableSequencedMap(new LinkedHashMap<>(from.tools));
        limits = Collections.unmodifiableSequencedMap(new TreeMap<>(from.limits));
        var used = new TreeMap<String, Action<?, ?>>(Checks.CODE_POINTS);
        for (Tool<?, ?> tool : tools.values()) {
            tool.grants().actions().forEach(action -> Checks.add(toString(), used, action));
        }
        actions = List.copyOf(used.values());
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
        return new Builder<>(name, subject, output);
    }

    @Override
    public String name() {
        return name;
    }

    Class<C> subject() {
        return subject;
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

    /** What the tools can commit between them. */
    List<Action<?, ?>> actions() {
        return actions;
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
        private final Class<O> output;
        private final LinkedHashMap<String, Tool<?, ?>> tools = new LinkedHashMap<>();
        private final TreeMap<String, Long> limits = new TreeMap<>();
        private Model model;
        private String instructions;

        private Builder(String name, Class<C> subject, Class<O> output) {
            this.name = Checks.name("agent", name);
            this.subject = subject;
            this.output = output;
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
         * Adds tools. Each application then binds {@link Application.AgentBinding#tool}.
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
         * Checks the options.
         *
         * @return the definition, which later changes to this builder do not affect
         * @throws IllegalArgumentException if something is missing or a type has no portable form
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
