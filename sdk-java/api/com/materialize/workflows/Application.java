package com.materialize.workflows;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * An {@link ApplicationDefinition} with code for everything that needs it. It is immutable, and several
 * connections can share it.
 *
 * {@snippet :
 * var app = Application.builder(DEFINITION);
 * app.bind(QUOTE).handle(Shipping::quote);
 * app.bind(CHARGE).apply(payments::charge);
 * return app.build();
 * }
 *
 * <p>Bindings belong to one application. Another can bind other code to the same definitions, such as a
 * scripted service in a test.
 */
public final class Application {
    private final ApplicationDefinition definition;
    private final Callbacks callbacks;

    private Application(ApplicationDefinition definition, Callbacks callbacks) {
        this.definition = definition;
        this.callbacks = callbacks;
    }

    /**
     * Starts to bind code to a definition.
     *
     * @param definition what the application declares
     * @return a builder
     */
    public static Builder builder(ApplicationDefinition definition) {
        return new Builder(Objects.requireNonNull(definition, "definition"));
    }

    /**
     * Returns the declarations.
     *
     * @return the definition that this was built from
     */
    public ApplicationDefinition definition() {
        return definition;
    }

    Callbacks callbacks() {
        return callbacks;
    }

    private static <H> H once(Definition definition, String what, H current, H handler) {
        Objects.requireNonNull(handler, () -> definition + ": " + what);
        if (current != null) {
            throw new IllegalStateException(definition + ": " + what + " is already bound");
        }
        return handler;
    }

    /** Collects the code of one application. */
    public static final class Builder {
        private final ApplicationDefinition definition;
        private final Map<Definition, ActionBinding<?, ?>> actions = new IdentityHashMap<>();
        private final Map<Definition, FunctionBinding<?, ?>> functions = new IdentityHashMap<>();
        private final Map<Definition, DecisionBinding<?, ?>> decisions = new IdentityHashMap<>();
        private final Map<Definition, LoopBinding<?, ?>> loops = new IdentityHashMap<>();
        private final Map<Definition, SagaBinding<?, ?>> sagas = new IdentityHashMap<>();
        private final Map<Definition, AgentBinding<?, ?>> agents = new IdentityHashMap<>();
        private final Map<Definition, ModelBinding> models = new IdentityHashMap<>();

        private Builder(ApplicationDefinition definition) {
            this.definition = definition;
        }

        /**
         * Binds the code of an action.
         *
         * @param action an action of this application
         * @param <T> the target
         * @param <R> the receipt
         * @return where to put its handlers
         * @throws IllegalArgumentException if the application does not have this definition
         */
        @SuppressWarnings("unchecked") // The map has the binding of an action under that action.
        public <T, R> ActionBinding<T, R> bind(Action<T, R> action) {
            known(action);
            return (ActionBinding<T, R>) actions.computeIfAbsent(action, _ -> new ActionBinding<>(action));
        }

        /**
         * Binds the code of a compute.
         *
         * @param compute a compute of this application
         * @param <I> the input
         * @param <O> the answer
         * @return where to put its handler
         * @throws IllegalArgumentException if the application does not have this definition
         */
        public <I, O> FunctionBinding<I, O> bind(Compute<I, O> compute) {
            known(compute);
            return function(compute, compute.input(), compute.output());
        }

        /**
         * Binds the code of a workflow.
         *
         * @param workflow a workflow of this application
         * @param <I> the row that starts it
         * @param <O> the result
         * @return where to put its handler
         * @throws IllegalArgumentException if the application does not have this definition
         */
        public <I, O> FunctionBinding<I, O> bind(Workflow<I, O> workflow) {
            known(workflow);
            return function(workflow, workflow.over().row(), workflow.output());
        }

        /**
         * Binds the code of a decision.
         *
         * @param decision a decision of this application
         * @param <I> the row to decide
         * @param <O> the result
         * @return where to put its handler and its rules
         * @throws IllegalArgumentException if the application does not have this definition
         */
        @SuppressWarnings("unchecked") // The map has the binding of a decision under that decision.
        public <I, O> DecisionBinding<I, O> bind(Decision<I, O> decision) {
            known(decision);
            return (DecisionBinding<I, O>) decisions.computeIfAbsent(decision, _ -> new DecisionBinding<>(decision));
        }

        /**
         * Binds the code of a loop.
         *
         * @param loop a loop of this application
         * @param <S> the state
         * @param <I> the input
         * @return where to put its step
         * @throws IllegalArgumentException if the application does not have this definition
         */
        @SuppressWarnings("unchecked") // The map has the binding of a loop under that loop.
        public <S, I> LoopBinding<S, I> bind(Loop<S, I> loop) {
            known(loop);
            return (LoopBinding<S, I>) loops.computeIfAbsent(loop, _ -> new LoopBinding<>(loop));
        }

        /**
         * Binds the code of a saga.
         *
         * @param saga a saga of this application
         * @param <I> the row that starts it
         * @param <O> the result if every step goes through
         * @return where to put its handler
         * @throws IllegalArgumentException if the application does not have this definition
         */
        @SuppressWarnings("unchecked") // The map has the binding of a saga under that saga.
        public <I, O> SagaBinding<I, O> bind(Saga<I, O> saga) {
            known(saga);
            return (SagaBinding<I, O>) sagas.computeIfAbsent(saga, _ -> new SagaBinding<>(saga));
        }

        /**
         * Binds the tools of an agent.
         *
         * @param agent an agent of this application
         * @param <C> the case that it works on
         * @param <O> the final answer
         * @return where to put the code of its tools
         * @throws IllegalArgumentException if the application does not have this definition
         */
        @SuppressWarnings("unchecked") // The map has the binding of an agent under that agent.
        public <C, O> AgentBinding<C, O> bind(Agent<C, O> agent) {
            known(agent);
            return (AgentBinding<C, O>) agents.computeIfAbsent(agent, _ -> new AgentBinding<>(agent));
        }

        /**
         * Binds the code that asks a model.
         *
         * @param model a model of this application
         * @return where to put its handler
         * @throws IllegalArgumentException if the application does not have this definition
         */
        public ModelBinding bind(Model model) {
            known(model);
            return models.computeIfAbsent(model, _ -> new ModelBinding(model));
        }

        /**
         * Checks that everything has the code it needs.
         *
         * @return the application, which later changes to this builder do not affect
         * @throws IllegalStateException if code is missing. The message lists every gap
         */
        public Application build() {
            var problems = new ArrayList<String>();
            var boundFunctions = new HashMap<String, Callbacks.Function<?, ?>>();
            var boundDecisions = new HashMap<String, Callbacks.Decider<?, ?>>();
            var generated = new HashMap<String, Callbacks.Generated>();
            for (Definition function : definition.functions()) {
                switch (function) {
                    case Decision<?, ?> decision -> {
                        DecisionBinding<?, ?> binding = bind(decision);
                        binding.check(problems);
                        boundDecisions.put(decision.name(), binding.callback());
                    }
                    case Loop<?, ?> loop -> bind(loop).generate(problems, generated);
                    case Saga<?, ?> saga -> bind(saga).generate(problems, generated);
                    case Agent<?, ?> agent -> bind(agent).generate(problems, generated);
                    default -> {
                        FunctionBinding<?, ?> binding = functions.get(function);
                        if (binding == null || binding.handler == null) {
                            problems.add(function + " needs handle");
                        } else {
                            boundFunctions.put(function.name(), binding.callback());
                        }
                    }
                }
            }
            var boundModels = new HashMap<String, ModelHandler>();
            for (Model model : definition.models()) {
                ModelBinding binding = bind(model);
                if (binding.handler == null) {
                    problems.add(model + " needs reply");
                }
                boundModels.put(model.name(), binding.handler);
            }
            var boundActions = new HashMap<String, Callbacks.Provider<?, ?>>();
            for (Action<?, ?> action : definition.actions()) {
                ActionBinding<?, ?> binding = bind(action);
                binding.check(problems);
                boundActions.put(action.name(), binding.callback());
            }
            if (!problems.isEmpty()) {
                throw new IllegalStateException(definition + ": " + String.join(", ", problems));
            }
            return new Application(
                    definition, new Callbacks(boundFunctions, boundDecisions, boundActions, generated, boundModels));
        }

        @SuppressWarnings("unchecked") // The map has the binding of a function under that function.
        private <I, O> FunctionBinding<I, O> function(Definition function, Class<I> input, Class<O> output) {
            return (FunctionBinding<I, O>)
                    functions.computeIfAbsent(function, _ -> new FunctionBinding<>(function, input, output));
        }

        private void known(Definition wanted) {
            Objects.requireNonNull(wanted, "definition");
            if (!definition.contains(wanted)) {
                throw new IllegalArgumentException(definition + ": this " + wanted
                        + " is not part of it. Bind the same constant that the application was defined with");
            }
        }
    }

    /**
     * The code of a workflow or compute.
     *
     * @param <I> the input
     * @param <O> the result
     */
    public static final class FunctionBinding<I, O> {
        private final Definition definition;
        private final Class<I> input;
        private final Class<O> output;
        private WorkflowHandler<I, O> handler;

        private FunctionBinding(Definition definition, Class<I> input, Class<O> output) {
            this.definition = definition;
            this.input = input;
            this.output = output;
        }

        /**
         * Sets the code to run.
         *
         * @param handler a deterministic function
         * @throws IllegalStateException if it is set already
         */
        public void handle(WorkflowHandler<I, O> handler) {
            this.handler = once(definition, "handle", this.handler, handler);
        }

        private Callbacks.Function<I, O> callback() {
            return new Callbacks.Function<>(definition, input, output, handler);
        }
    }

    /**
     * The code of a decision. Set {@link #handle}, and {@link #rules} exactly if the definition has
     * limitedBy. The order does not matter.
     *
     * @param <I> the row to decide
     * @param <O> the result
     */
    public static final class DecisionBinding<I, O> {
        private final Decision<I, O> definition;
        private DecisionHandler<I, O> handler;
        private Policy<I> policy;

        private DecisionBinding(Decision<I, O> definition) {
            this.definition = definition;
        }

        /**
         * Sets the code to run.
         *
         * @param handler a deterministic function that only reads
         * @return this binding
         * @throws IllegalStateException if it is set already
         */
        public DecisionBinding<I, O> handle(DecisionHandler<I, O> handler) {
            this.handler = once(definition, "handle", this.handler, handler);
            return this;
        }

        /**
         * Sets the policy of a decision. It judges the row that the handler got, and not the proposal.
         *
         * @param policy says what each row needs and takes
         * @return this binding
         * @throws IllegalStateException if it is set already or the definition has no limitedBy
         */
        public DecisionBinding<I, O> rules(Policy<I> policy) {
            if (!definition.rules().declared()) {
                throw new IllegalStateException(definition + ": declare limitedBy to bind rules");
            }
            this.policy = once(definition, "rules", this.policy, policy);
            return this;
        }

        private void check(List<String> problems) {
            if (handler == null) {
                problems.add(definition + " needs handle");
            }
            if (policy == null && definition.rules().declared()) {
                problems.add(definition + " needs rules");
            }
        }

        private Callbacks.Decider<I, O> callback() {
            return new Callbacks.Decider<>(definition, handler, policy);
        }
    }

    /**
     * The code of a loop.
     *
     * @param <S> the state
     * @param <I> the input
     */
    public static final class LoopBinding<S, I> {
        private final Loop<S, I> definition;
        private LoopHandler<S, I> handler;

        private LoopBinding(Loop<S, I> definition) {
            this.definition = definition;
        }

        /**
         * Sets the code of one step.
         *
         * @param handler a deterministic function
         * @throws IllegalStateException if it is set already
         */
        public void step(LoopHandler<S, I> handler) {
            this.handler = once(definition, "step", this.handler, handler);
        }

        private void generate(List<String> problems, Map<String, Callbacks.Generated> out) {
            if (handler == null) {
                problems.add(definition + " needs step");
                return;
            }
            String name = definition.name();
            LoopHandler<S, I> step = handler;
            out.put(name, (host, arguments) -> Loops.step(host, definition, step, arguments));
            out.put(Loops.range(name), (host, arguments) -> Loops.range(host, name, arguments));
        }
    }

    /**
     * The code of a saga.
     *
     * @param <I> the row that starts it
     * @param <O> the result if every step goes through
     */
    public static final class SagaBinding<I, O> {
        private final Saga<I, O> definition;
        private SagaHandler<I, O> handler;

        private SagaBinding(Saga<I, O> definition) {
            this.definition = definition;
        }

        /**
         * Sets the code to run.
         *
         * @param handler a deterministic function
         * @throws IllegalStateException if it is set already
         */
        public void handle(SagaHandler<I, O> handler) {
            this.handler = once(definition, "handle", this.handler, handler);
        }

        private void generate(List<String> problems, Map<String, Callbacks.Generated> out) {
            if (handler == null) {
                problems.add(definition + " needs handle");
                return;
            }
            SagaHandler<I, O> body = handler;
            out.put(definition.name(), (host, row) -> Sagas.run(host, definition, body, row));
        }
    }

    /**
     * The code of the tools of an agent. Bind each one. The order does not matter.
     *
     * @param <C> the case that the agent works on
     * @param <O> the final answer
     */
    public static final class AgentBinding<C, O> {
        private final Agent<C, O> definition;
        private final Map<String, Agents.BoundTool<C, ?, ?>> tools = new HashMap<>();

        private AgentBinding(Agent<C, O> definition) {
            this.definition = definition;
        }

        /**
         * Sets the code of a tool. For a {@linkplain Tool#proposing proposing} tool it returns the target.
         *
         * @param tool a tool of this agent
         * @param handler a deterministic function
         * @param <A> the arguments
         * @param <R> the result
         * @return this binding
         * @throws IllegalArgumentException if the agent does not have this tool
         * @throws IllegalStateException if it is set already
         */
        public <A, R> AgentBinding<C, O> tool(Tool<A, R> tool, ToolHandler<C, A, R> handler) {
            if (definition.tools().get(tool.name()) != tool) {
                throw new IllegalArgumentException(definition + ": this " + tool
                        + " is not part of it. Bind the same constant that the agent was defined with");
            }
            Objects.requireNonNull(handler, () -> definition + ": " + tool);
            if (tools.putIfAbsent(tool.name(), new Agents.BoundTool<>(tool, handler)) != null) {
                throw new IllegalStateException(definition + ": " + tool + " is already bound");
            }
            return this;
        }

        private void generate(List<String> problems, Map<String, Callbacks.Generated> out) {
            for (Tool<?, ?> tool : definition.tools().values()) {
                if (!tools.containsKey(tool.name())) {
                    problems.add(definition + " needs " + tool);
                }
            }
            var bound = new Agents.Bound<>(definition, tools);
            String turn = Agents.turn(definition.name());
            out.put(definition.name(), (host, arguments) -> Agents.run(host, definition, arguments));
            out.put(turn, (host, arguments) -> Agents.step(host, bound, arguments));
            out.put(Loops.range(turn), (host, arguments) -> Loops.range(host, turn, arguments));
        }
    }

    /** The code that asks a model. */
    public static final class ModelBinding {
        private final Model definition;
        private ModelHandler handler;

        private ModelBinding(Model definition) {
            this.definition = definition;
        }

        /**
         * Sets the code that asks the provider.
         *
         * @param handler calls the service
         * @throws IllegalStateException if it is set already
         */
        public void reply(ModelHandler handler) {
            this.handler = once(definition, "reply", this.handler, handler);
        }
    }

    /**
     * The code of an action. Set {@link #apply}, and {@link #rules}, {@link #lookup}, {@link #undo} and
     * {@link #compensate} exactly if the definition declares them. The order does not matter.
     *
     * @param <T> the target
     * @param <R> the receipt
     */
    public static final class ActionBinding<T, R> {
        private final Action<T, R> definition;
        private ActionHandler<T, R> apply;
        private ActionHandler<T, R> lookup;
        private CompensationHandler<R> compensate;
        private UndoHandler<R> undo;
        private Policy<T> policy;

        private ActionBinding(Action<T, R> definition) {
            this.definition = definition;
        }

        /**
         * Sets the code that makes the change.
         *
         * @param handler calls the service
         * @return this binding
         * @throws IllegalStateException if it is set already
         */
        public ActionBinding<T, R> apply(ActionHandler<T, R> handler) {
            apply = once(definition, "apply", apply, handler);
            return this;
        }

        /**
         * Sets the code that finds out what became of an unknown request. Throw
         * {@link EffectUnknownException} to be asked again.
         *
         * @param handler asks the service about {@link ActionContext#id}
         * @return this binding
         * @throws IllegalStateException if it is set already or the definition has no lookupEvery
         */
        public ActionBinding<T, R> lookup(ActionHandler<T, R> handler) {
            if (definition.lookupMillis() == 0) {
                throw new IllegalStateException(definition + ": declare lookupEvery to bind a lookup");
            }
            lookup = once(definition, "lookup", lookup, handler);
            return this;
        }

        /**
         * Sets the code that reverses the action for a {@link Saga}.
         *
         * @param handler calls the service with the receipt
         * @return this binding
         * @throws IllegalStateException if it is set already or the definition is not compensable
         */
        public ActionBinding<T, R> compensate(CompensationHandler<R> handler) {
            if (!definition.isCompensable()) {
                throw new IllegalStateException(definition + ": declare compensable to bind a compensation");
            }
            compensate = once(definition, "compensate", compensate, handler);
            return this;
        }

        /**
         * Sets the code that ends a hold.
         *
         * @param handler calls the service with the receipt
         * @return this binding
         * @throws IllegalStateException if it is set already or the definition is not undoable
         */
        public ActionBinding<T, R> undo(UndoHandler<R> handler) {
            if (!definition.isUndoable()) {
                throw new IllegalStateException(definition + ": declare undoable to bind an undo");
            }
            undo = once(definition, "undo", undo, handler);
            return this;
        }

        /**
         * Sets the policy of a request.
         *
         * @param policy says what each target needs and takes
         * @return this binding
         * @throws IllegalStateException if it is set already or the definition has no limitedBy
         */
        public ActionBinding<T, R> rules(Policy<T> policy) {
            if (!definition.rules().declared()) {
                throw new IllegalStateException(definition + ": declare limitedBy to bind rules");
            }
            this.policy = once(definition, "rules", this.policy, policy);
            return this;
        }

        private void check(List<String> problems) {
            if (apply == null) {
                problems.add(definition + " needs apply");
            }
            if (lookup == null && definition.lookupMillis() > 0) {
                problems.add(definition + " needs lookup");
            }
            if (compensate == null && definition.isCompensable()) {
                problems.add(definition + " needs compensate");
            }
            if (undo == null && definition.isUndoable()) {
                problems.add(definition + " needs undo");
            }
            if (policy == null && definition.rules().declared()) {
                problems.add(definition + " needs rules");
            }
        }

        private Callbacks.Provider<T, R> callback() {
            return new Callbacks.Provider<>(definition, apply, lookup, compensate, undo, policy);
        }
    }
}
