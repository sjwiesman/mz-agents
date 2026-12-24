package com.materialize.workflows;

import java.util.List;
import java.util.TreeMap;

/**
 * Everything that a function can reach, sorted by name. The calls are computes, loops and agents. It can
 * commit the actions and maintain the holds. Only a workflow has holds.
 */
record Grants(
        List<View<?>> views, List<Definition> calls, List<Action<?, ?>> actions, List<Action<?, ?>> holds) {

    /** The actions that something a function calls can commit. */
    private static List<Action<?, ?>> actions(Definition called) {
        return switch (called) {
            case Compute<?, ?> compute -> compute.grants().actions();
            case Loop<?, ?> loop -> loop.grants().actions();
            case Agent<?, ?> agent -> agent.actions();
            default -> throw new AssertionError(called);
        };
    }

    static final class Builder {
        private final String where;
        private final TreeMap<String, View<?>> views = new TreeMap<>(Checks.CODE_POINTS);
        private final TreeMap<String, Definition> calls = new TreeMap<>(Checks.CODE_POINTS);
        private final TreeMap<String, Action<?, ?>> actions = new TreeMap<>(Checks.CODE_POINTS);
        private final TreeMap<String, Action<?, ?>> holds = new TreeMap<>(Checks.CODE_POINTS);

        Builder(String where) {
            this.where = where;
        }

        void reads(View<?>... granted) {
            for (View<?> view : granted) {
                Checks.add(where, views, view);
            }
        }

        void calls(Definition... granted) {
            for (Definition called : granted) {
                Checks.add(where, calls, called);
            }
        }

        void commits(Action<?, ?>... granted) {
            for (Action<?, ?> action : granted) {
                Checks.add(where, actions, action);
            }
        }

        void maintains(Action<?, ?>... granted) {
            for (Action<?, ?> action : granted) {
                Checks.add(where, holds, action);
            }
        }

        /** Each header names every change that its calls can make, so a reader sees them in one place. */
        Grants build() {
            for (Definition called : calls.values()) {
                for (Action<?, ?> action : actions(called)) {
                    if (actions.get(action.name()) != action) {
                        throw new IllegalArgumentException(
                                where + ": it calls " + called + ", so it must list " + action + " in commits too");
                    }
                }
            }
            return new Grants(
                    List.copyOf(views.values()),
                    List.copyOf(calls.values()),
                    List.copyOf(actions.values()),
                    List.copyOf(holds.values()));
        }
    }
}
