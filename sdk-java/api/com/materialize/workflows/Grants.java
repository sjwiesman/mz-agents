package com.materialize.workflows;

import java.util.List;
import java.util.TreeMap;
import java.util.stream.Stream;

/**
 * Everything that a function can reach, sorted by name.
 *
 * @param views the views that it reads
 * @param outputs the workflows, decisions, sagas and agents whose results it reads
 * @param calls the computes, loops and agents that it runs
 * @param observes the observables that it asks
 * @param actions the actions that it, or anything it calls, can commit
 * @param holds the actions that it, or anything it calls, can hold
 */
record Grants(
        List<View<?>> views,
        List<Definition> outputs,
        List<Definition> calls,
        List<Observable<?, ?>> observes,
        List<Action<?, ?>> actions,
        List<Action<?, ?>> holds) {

    /** The grants behind something that a function calls. An agent has those of each tool. */
    private static Stream<Grants> behind(Definition called) {
        return switch (called) {
            case Compute<?, ?> compute -> Stream.of(compute.grants());
            case Loop<?, ?> loop -> Stream.of(loop.grants());
            case Agent<?, ?> agent -> agent.tools().values().stream().map(Tool::grants);
            default -> throw new AssertionError(called);
        };
    }

    static final class Builder {
        private final String where;
        private final TreeMap<String, View<?>> views = new TreeMap<>(Checks.CODE_POINTS);
        private final TreeMap<String, Definition> outputs = new TreeMap<>(Checks.CODE_POINTS);
        private final TreeMap<String, Definition> calls = new TreeMap<>(Checks.CODE_POINTS);
        private final TreeMap<String, Observable<?, ?>> observes = new TreeMap<>(Checks.CODE_POINTS);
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

        void reads(Workflow<?, ?>... granted) {
            for (Workflow<?, ?> workflow : granted) {
                Checks.add(where, outputs, workflow);
            }
        }

        void reads(Decision<?, ?>... granted) {
            for (Decision<?, ?> decision : granted) {
                Checks.add(where, outputs, decision);
            }
        }

        void reads(Saga<?, ?>... granted) {
            for (Saga<?, ?> saga : granted) {
                Checks.add(where, outputs, saga);
            }
        }

        /** Only an agent over a view has a result for each row. */
        void reads(Agent<?, ?>... granted) {
            for (Agent<?, ?> agent : granted) {
                Checks.add(where, outputs, agent);
                if (agent.over().isEmpty()) {
                    throw new IllegalArgumentException(
                            where + ": " + agent + " works on a case, so list it in agents and run it");
                }
            }
        }

        void calls(Definition... granted) {
            for (Definition called : granted) {
                Checks.add(where, calls, called);
                if (called instanceof Agent<?, ?> agent && agent.over().isPresent()) {
                    throw new IllegalArgumentException(
                            where + ": " + agent + " works on a view, so list it in reads and read its run");
                }
            }
        }

        void observes(Observable<?, ?>... granted) {
            for (Observable<?, ?> observable : granted) {
                Checks.add(where, observes, observable);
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
                if (!action.isUndoable()) {
                    throw new IllegalArgumentException(where + ": declare " + action + " as undoable to hold it");
                }
            }
        }

        /** Each header names every change that its calls can make, so a reader sees them in one place. */
        Grants build() {
            for (Definition called : calls.values()) {
                behind(called).forEach(grants -> {
                    covers(called, grants.actions(), actions, "commits");
                    covers(called, grants.holds(), holds, "maintains");
                });
            }
            return new Grants(
                    List.copyOf(views.values()),
                    List.copyOf(outputs.values()),
                    List.copyOf(calls.values()),
                    List.copyOf(observes.values()),
                    List.copyOf(actions.values()),
                    List.copyOf(holds.values()));
        }

        private void covers(
                Definition called, List<Action<?, ?>> needed, TreeMap<String, Action<?, ?>> listed, String list) {
            for (Action<?, ?> action : needed) {
                if (listed.get(action.name()) != action) {
                    throw new IllegalArgumentException(
                            where + ": it calls " + called + ", so it must list " + action + " in " + list + " too");
                }
            }
        }
    }
}
