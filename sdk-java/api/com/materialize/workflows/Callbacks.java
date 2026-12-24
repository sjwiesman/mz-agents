package com.materialize.workflows;

import java.util.List;
import java.util.Map;

/**
 * The code of one application by portable name. A host uses it to run what the core asks for by name. No
 * definition refers to it.
 */
record Callbacks(
        Map<String, Function<?, ?>> functions,
        Map<String, Decider<?, ?>> decisions,
        Map<String, Provider<?, ?>> actions,
        Map<String, Generated> generated,
        Map<String, ModelHandler> models) {
    Callbacks {
        functions = Map.copyOf(functions);
        decisions = Map.copyOf(decisions);
        actions = Map.copyOf(actions);
        generated = Map.copyOf(generated);
        models = Map.copyOf(models);
    }

    /** A function that the core wrote for a loop, a saga or an agent. Its arguments and its result are JSON. */
    @FunctionalInterface
    interface Generated {
        String run(Host host, String arguments) throws EffectUnknownException;
    }

    /** A compute or workflow, with the native types that a host converts to and from. */
    record Function<I, O>(
            Definition definition, Class<I> input, Class<O> output, WorkflowHandler<I, O> handler) {}

    /** Code that can have a policy. The policy is null exactly if the definition lists no pool. */
    sealed interface Ruled<T> {
        Definition definition();

        /** The type that the policy judges. */
        Class<T> subject();

        List<Pool> pools();

        Policy<T> policy();

        /** Evaluates the policy and rejects what the definition does not grant. */
        default List<Rule> rules(T subject) {
            List<Rule> rules = List.copyOf(policy().rules(subject));
            for (Rule rule : rules) {
                Pool pool = switch (rule) {
                    case Rule.Take take -> take.pool();
                };
                if (!pools().contains(pool)) {
                    throw new IllegalStateException(
                            definition() + ": its policy names " + pool + ", which limitedBy does not list");
                }
            }
            return rules;
        }
    }

    /** A decision. Its policy judges the row that its handler gets. */
    record Decider<I, O>(Decision<I, O> definition, DecisionHandler<I, O> handler, Policy<I> policy)
            implements Ruled<I> {
        @Override
        public Class<I> subject() {
            return definition.over().row();
        }

        @Override
        public List<Pool> pools() {
            return definition.pools();
        }
    }

    /** An action. The lookup, the compensation and the undo are null exactly if the definition declares none. */
    record Provider<T, R>(
            Action<T, R> definition,
            ActionHandler<T, R> apply,
            ActionHandler<T, R> lookup,
            CompensationHandler<R> compensate,
            UndoHandler<R> undo,
            Policy<T> policy)
            implements Ruled<T> {
        @Override
        public Class<T> subject() {
            return definition.target();
        }

        @Override
        public List<Pool> pools() {
            return definition.pools();
        }
    }
}
