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
         * Checks that everything has the code it needs.
         *
         * @return the application, which later changes to this builder do not affect
         * @throws IllegalStateException if code is missing. The message lists every gap
         */
        public Application build() {
            var problems = new ArrayList<String>();
            var boundFunctions = new HashMap<String, Callbacks.Function<?, ?>>();
            var boundDecisions = new HashMap<String, Callbacks.Decider<?, ?>>();
            for (Definition function : definition.functions()) {
                if (function instanceof Decision<?, ?> decision) {
                    DecisionBinding<?, ?> binding = bind(decision);
                    binding.check(problems);
                    boundDecisions.put(decision.name(), binding.callback());
                    continue;
                }
                FunctionBinding<?, ?> binding = functions.get(function);
                if (binding == null || binding.handler == null) {
                    problems.add(function + " needs handle");
                } else {
                    boundFunctions.put(function.name(), binding.callback());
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
            return new Application(definition, new Callbacks(boundFunctions, boundDecisions, boundActions));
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
         * @param policy says what each row takes
         * @return this binding
         * @throws IllegalStateException if it is set already or the definition has no limitedBy
         */
        public DecisionBinding<I, O> rules(Policy<I> policy) {
            if (definition.pools().isEmpty()) {
                throw new IllegalStateException(definition + ": declare limitedBy to bind rules");
            }
            this.policy = once(definition, "rules", this.policy, policy);
            return this;
        }

        private void check(List<String> problems) {
            if (handler == null) {
                problems.add(definition + " needs handle");
            }
            if (policy == null && !definition.pools().isEmpty()) {
                problems.add(definition + " needs rules");
            }
        }

        private Callbacks.Decider<I, O> callback() {
            return new Callbacks.Decider<>(definition, handler, policy);
        }
    }

    /**
     * The code of an action. Set {@link #apply}, and {@link #rules} and {@link #lookup} exactly if the
     * definition declares them. The order does not matter.
     *
     * @param <T> the target
     * @param <R> the receipt
     */
    public static final class ActionBinding<T, R> {
        private final Action<T, R> definition;
        private ActionHandler<T, R> apply;
        private ActionHandler<T, R> lookup;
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
         * Sets the policy of a request.
         *
         * @param policy says what each target takes
         * @return this binding
         * @throws IllegalStateException if it is set already or the definition has no limitedBy
         */
        public ActionBinding<T, R> rules(Policy<T> policy) {
            if (definition.pools().isEmpty()) {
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
            if (policy == null && !definition.pools().isEmpty()) {
                problems.add(definition + " needs rules");
            }
        }

        private Callbacks.Provider<T, R> callback() {
            return new Callbacks.Provider<>(definition, apply, lookup, policy);
        }
    }
}
