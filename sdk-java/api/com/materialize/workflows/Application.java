package com.materialize.workflows;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Function;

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

    private static void limited(Definition definition, RuleSet rules) {
        if (!rules.declared()) {
            throw new IllegalStateException(definition + ": declare limitedBy to bind rules");
        }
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
        private final Map<Definition, ObservableBinding<?, ?>> observables = new IdentityHashMap<>();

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
         * Binds the code of an agent.
         *
         * @param agent an agent of this application
         * @param <C> the case that it works on, or the row that starts it
         * @param <O> the final answer
         * @return where to put its tools, its account and, over a view, its prompt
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
         * Binds the code of an observable.
         *
         * @param observable an observable of this application
         * @param <I> the input
         * @param <R> the answer
         * @return where to put its handler and its rules
         * @throws IllegalArgumentException if the application does not have this definition
         */
        @SuppressWarnings("unchecked") // The map has the binding of an observable under that observable.
        public <I, R> ObservableBinding<I, R> bind(Observable<I, R> observable) {
            known(observable);
            return (ObservableBinding<I, R>)
                    observables.computeIfAbsent(observable, _ -> new ObservableBinding<>(observable));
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
            var observers = new HashMap<String, Callbacks.Observer<?, ?, ?>>();
            var starts = new ArrayList<Runnable>();
            for (Observable<?, ?> observable : definition.observables()) {
                ObservableBinding<?, ?> binding = bind(observable);
                binding.check(problems);
                observers.put(observable.name(), binding.callback());
                if (binding.start != null) {
                    starts.add(binding.start);
                }
            }
            for (Model model : definition.models()) {
                ModelBinding binding = bind(model);
                binding.check(problems);
                observers.put(model.name(), binding.callback());
                if (binding.start != null) {
                    starts.add(binding.start);
                }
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
                    definition,
                    new Callbacks(boundFunctions, boundDecisions, boundActions, generated, observers, starts));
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
            limited(definition, definition.rules());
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
     * The code of an agent. Set each {@link #tool}, and {@link #prompt} exactly if the agent is over a view.
     * An {@link #account} is optional. The order does not matter.
     *
     * <p>Each call of a function gets its own copy of the case.
     *
     * @param <C> the case that the agent works on, or the row that starts it
     * @param <O> the final answer
     */
    public static final class AgentBinding<C, O> {
        private final Agent<C, O> definition;
        private final Map<String, Agents.BoundTool<C, ?, ?>> tools = new HashMap<>();
        private Function<C, String> prompt;
        private Function<C, String> account;

        private AgentBinding(Agent<C, O> definition) {
            this.definition = definition;
        }

        /**
         * Sets the code that turns a row into the question for the model.
         *
         * @param prompt a deterministic function that returns valid Unicode text
         * @return this binding
         * @throws IllegalStateException if it is set already or the agent has a case, whose prompt comes with
         *     each run
         */
        public AgentBinding<C, O> prompt(Function<C, String> prompt) {
            if (definition.over().isEmpty()) {
                throw new IllegalStateException(definition + ": only an agent over a view has a prompt to bind");
            }
            this.prompt = once(definition, "prompt", this.prompt, prompt);
            return this;
        }

        /**
         * Sets the code that says who pays for a run. The rules of the model see it as {@link Turn#account}.
         * Without it that is the name of the agent.
         *
         * @param account a deterministic function that returns valid Unicode text
         * @return this binding
         * @throws IllegalStateException if it is set already
         */
        public AgentBinding<C, O> account(Function<C, String> account) {
            this.account = once(definition, "account", this.account, account);
            return this;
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
            var bound = new Agents.Bound<>(definition, tools, Optional.ofNullable(account));
            String turn = Agents.turn(definition.name());
            if (definition.over().isEmpty()) {
                out.put(definition.name(), (host, arguments) -> Agents.run(host, definition, arguments));
            } else if (prompt == null) {
                problems.add(definition + " needs prompt");
            } else {
                Function<C, String> question = prompt;
                out.put(definition.name(), (host, row) -> Agents.follow(host, definition, question, row));
            }
            out.put(turn, (host, arguments) -> Agents.step(host, bound, arguments));
            out.put(Loops.range(turn), (host, arguments) -> Loops.range(host, turn, arguments));
        }
    }

    /**
     * The code that asks a model. Set {@link #reply} or {@link #replyMeasured}, and {@link #rules} exactly if
     * the definition has limitedBy. The order does not matter.
     */
    public static final class ModelBinding {
        private final Model definition;
        private MeasuredModelHandler handler;
        private TokenBound bound;
        private Policy<Turn> policy;
        private Runnable start;

        private ModelBinding(Model definition) {
            this.definition = definition;
            this.bound = TokenBound.of(definition.maxTokens());
        }

        /**
         * Binds an adapter and starts its client when a worker starts. The rules get the
         * {@linkplain ModelAdapter#bound bound} of the adapter.
         *
         * @param adapter a provider with the settings used to define this model
         * @return this binding
         * @throws IllegalArgumentException if the version or token limit differs
         * @throws IllegalStateException if a handler or startup hook is already bound
         */
        public ModelBinding adapter(ModelAdapter adapter) {
            if (!definition.version().equals(adapter.version()) || definition.maxTokens() != adapter.maxTokens()) {
                throw new IllegalArgumentException(definition + " has different provider settings");
            }
            if (handler != null || start != null) {
                throw new IllegalStateException(definition + " already has a reply handler or startup hook");
            }
            bound = TokenBound.of(adapter);
            return replyMeasured(adapter).start(() -> {
                try {
                    adapter.start();
                } catch (Exception failure) {
                    if (failure instanceof InterruptedException) {
                        Thread.currentThread().interrupt();
                    }
                    throw new IllegalStateException("could not start " + definition, failure);
                }
            });
        }

        /**
         * Sets the code that asks the provider. It reports no usage, so an estimate that the rules took stays
         * spent.
         *
         * @param handler calls the service
         * @return this binding
         * @throws IllegalStateException if it is set already
         */
        public ModelBinding reply(ModelHandler handler) {
            return replyMeasured(handler == null ? null : request -> Measured.unreported(handler.reply(request)));
        }

        /**
         * Sets the code that asks the provider and reports the tokens that it counted.
         *
         * @param handler calls the service
         * @return this binding
         * @throws IllegalStateException if it is set already
         */
        public ModelBinding replyMeasured(MeasuredModelHandler handler) {
            this.handler = once(definition, "reply", this.handler, handler);
            return this;
        }

        /**
         * Sets the policy of a turn, which all agents with this model share. A turn waits until its rules
         * pass, so use {@link Rule#waitFor} and not {@link Rule#require}.
         *
         * @param policy says what each turn needs and takes, usually an estimate of {@link Turn#bound}
         * @return this binding
         * @throws IllegalStateException if it is set already or the definition has no limitedBy
         */
        public ModelBinding rules(Policy<Turn> policy) {
            limited(definition, definition.rules());
            this.policy = once(definition, "rules", this.policy, policy);
            return this;
        }

        /**
         * Sets code that prepares the client, so that a missing credential fails at once. Each worker runs it
         * before it connects, so it can run more than once.
         *
         * @param start builds the client. What it throws ends the worker
         * @return this binding
         * @throws IllegalStateException if it is set already
         */
        public ModelBinding start(Runnable start) {
            this.start = once(definition, "start", this.start, start);
            return this;
        }

        private void check(List<String> problems) {
            if (handler == null) {
                problems.add(definition + " needs reply");
            }
            if (policy == null && definition.rules().declared()) {
                problems.add(definition + " needs rules");
            }
        }

        private Callbacks.Consulted callback() {
            return new Callbacks.Consulted(definition, handler, bound, policy);
        }
    }

    /**
     * The code of an observable. Set {@link #handle} or {@link #handleMeasured}, and {@link #rules} exactly if
     * the definition has limitedBy. The order does not matter.
     *
     * @param <I> the input
     * @param <R> the answer
     */
    public static final class ObservableBinding<I, R> {
        private final Observable<I, R> definition;
        private MeasuredObservationHandler<I, R> handler;
        private Policy<I> policy;
        private Runnable start;

        private ObservableBinding(Observable<I, R> definition) {
            this.definition = definition;
        }

        /**
         * Sets the code that asks the service. It reports no usage, so an estimate that the rules took stays
         * spent.
         *
         * @param handler calls the service
         * @return this binding
         * @throws IllegalStateException if it is set already
         */
        public ObservableBinding<I, R> handle(ObservationHandler<I, R> handler) {
            return handleMeasured(handler == null ? null : input -> Measured.unreported(handler.handle(input)));
        }

        /**
         * Sets the code that asks the service and reports what the call used.
         *
         * @param handler calls the service
         * @return this binding
         * @throws IllegalStateException if it is set already
         */
        public ObservableBinding<I, R> handleMeasured(MeasuredObservationHandler<I, R> handler) {
            this.handler = once(definition, "handle", this.handler, handler);
            return this;
        }

        /**
         * Sets the policy of a call. The call waits until its rules pass, so use {@link Rule#waitFor} and not
         * {@link Rule#require}.
         *
         * @param policy says what each input needs and takes
         * @return this binding
         * @throws IllegalStateException if it is set already or the definition has no limitedBy
         */
        public ObservableBinding<I, R> rules(Policy<I> policy) {
            limited(definition, definition.rules());
            this.policy = once(definition, "rules", this.policy, policy);
            return this;
        }

        /**
         * Sets code that prepares the client, so that a missing credential fails at once. Each worker runs it
         * before it connects, so it can run more than once.
         *
         * @param start builds the client. What it throws ends the worker
         * @return this binding
         * @throws IllegalStateException if it is set already
         */
        public ObservableBinding<I, R> start(Runnable start) {
            this.start = once(definition, "start", this.start, start);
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

        private Callbacks.Asked<I, R> callback() {
            return new Callbacks.Asked<>(definition, handler, policy);
        }
    }

    /**
     * The code of an action. Set {@link #apply} or {@link #applyMeasured}, and {@link #rules},
     * {@link #update}, {@link #lookup}, {@link #undo} and {@link #compensate} exactly if the definition
     * declares them. An {@linkplain Action#allocation allocation} has rules and nothing else. The order does
     * not matter.
     *
     * @param <T> the target
     * @param <R> the receipt
     */
    public static final class ActionBinding<T, R> {
        private final Action<T, R> definition;
        private MeasuredActionHandler<T, R> apply;
        private MeasuredUpdateHandler<T, R> update;
        private ActionHandler<T, R> lookup;
        private CompensationHandler<R> compensate;
        private UndoHandler<R> undo;
        private Policy<T> policy;

        private ActionBinding(Action<T, R> definition) {
            this.definition = definition;
        }

        /**
         * Sets the code that makes the change. It reports no usage, so an estimate that the rules took stays
         * spent.
         *
         * @param handler calls the service
         * @return this binding
         * @throws IllegalStateException if it is set already or the definition is an allocation
         */
        public ActionBinding<T, R> apply(ActionHandler<T, R> handler) {
            return applyMeasured(
                    handler == null
                            ? null
                            : (request, target) -> Measured.unreported(handler.handle(request, target)));
        }

        /**
         * Sets the code that makes the change and reports what the call used.
         *
         * @param handler calls the service
         * @return this binding
         * @throws IllegalStateException if it is set already or the definition is an allocation
         */
        public ActionBinding<T, R> applyMeasured(MeasuredActionHandler<T, R> handler) {
            external("apply");
            apply = once(definition, "apply", apply, handler);
            return this;
        }

        /**
         * Sets the code that changes a hold when its target changes and its key does not.
         *
         * @param handler calls the service with the latest receipt and the new target
         * @return this binding
         * @throws IllegalStateException if it is set already or the definition is not updatable
         */
        public ActionBinding<T, R> update(UpdateHandler<T, R> handler) {
            return updateMeasured(
                    handler == null
                            ? null
                            : (request, receipt, target) ->
                                    Measured.unreported(handler.handle(request, receipt, target)));
        }

        /**
         * Sets the code that changes a hold, like {@link #update}, and reports what the call used.
         *
         * @param handler calls the service with the latest receipt and the new target
         * @return this binding
         * @throws IllegalStateException if it is set already or the definition is not updatable
         */
        public ActionBinding<T, R> updateMeasured(MeasuredUpdateHandler<T, R> handler) {
            external("update");
            if (!definition.isUpdatable()) {
                throw new IllegalStateException(definition + ": declare updatable to bind an update");
            }
            update = once(definition, "update", update, handler);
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
            external("lookup");
            if (definition.lookupMillis() == 0) {
                throw new IllegalStateException(definition + ": declare lookupEvery to bind a lookup");
            }
            lookup = once(definition, "lookup", lookup, handler);
            return this;
        }

        /**
         * Sets the code that reverses the action for a {@link Saga}. For an action that is only undoable, a
         * saga uses {@link #undo}.
         *
         * @param handler calls the service with the receipt
         * @return this binding
         * @throws IllegalStateException if it is set already or the definition is not compensable
         */
        public ActionBinding<T, R> compensate(CompensationHandler<R> handler) {
            external("compensate");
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
            external("undo");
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
            limited(definition, definition.rules());
            this.policy = once(definition, "rules", this.policy, policy);
            return this;
        }

        /** Rejects a handler of an allocation, which the runtime carries out itself. */
        private void external(String what) {
            if (definition.isAllocation()) {
                throw new IllegalStateException(definition + ": an allocation has rules and no " + what);
            }
        }

        private void check(List<String> problems) {
            boolean external = !definition.isAllocation();
            if (apply == null && external) {
                problems.add(definition + " needs apply");
            }
            if (update == null && definition.isUpdatable()) {
                problems.add(definition + " needs update");
            }
            if (lookup == null && definition.lookupMillis() > 0) {
                problems.add(definition + " needs lookup");
            }
            if (compensate == null && definition.isCompensable()) {
                problems.add(definition + " needs compensate");
            }
            if (undo == null && definition.isUndoable() && external) {
                problems.add(definition + " needs undo");
            }
            if (policy == null && definition.rules().declared()) {
                problems.add(definition + " needs rules");
            }
        }

        private Callbacks.Provider<T, R> callback() {
            return new Callbacks.Provider<>(definition, apply, update, lookup, compensate, undo, policy);
        }
    }
}
