package com.materialize.workflows;

import java.util.List;
import java.util.Map;

/**
 * The code of one application by portable name. A host uses it to run what the core asks for by name. No
 * definition refers to it.
 */
record Callbacks(Map<String, Function<?, ?>> functions, Map<String, Provider<?, ?>> actions) {
    Callbacks {
        functions = Map.copyOf(functions);
        actions = Map.copyOf(actions);
    }

    /** A compute or workflow, with the native types that a host converts to and from. */
    record Function<I, O>(
            Definition definition, Class<I> input, Class<O> output, WorkflowHandler<I, O> handler) {}

    /** The lookup and the policy are null exactly if the definition declares none. */
    record Provider<T, R>(
            Action<T, R> definition, ActionHandler<T, R> apply, ActionHandler<T, R> lookup, Policy<T> policy) {

        /** Evaluates the policy and rejects what the definition does not grant. */
        List<Rule> rules(T target) {
            List<Rule> rules = List.copyOf(policy.rules(target));
            for (Rule rule : rules) {
                Pool pool = switch (rule) {
                    case Rule.Take take -> take.pool();
                };
                if (!definition.pools().contains(pool)) {
                    throw new IllegalStateException(
                            definition + ": its policy names " + pool + ", which limitedBy does not list");
                }
            }
            return rules;
        }
    }
}
