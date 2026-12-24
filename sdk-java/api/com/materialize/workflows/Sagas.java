package com.materialize.workflows;

import com.materialize.workflows.internal.host.Answer;

/** Runs the body of a saga, and then what the core decides after a step without a receipt. */
final class Sagas {
    /** Unwinds the body. The plan knows why. It is an Error so that {@code catch (Exception)} lets it pass. */
    private static final class Stopped extends Error {
        private static final long serialVersionUID = 1L;

        Stopped() {
            super("the saga has stopped", null, false, false);
        }
    }

    private Sagas() {}

    static <I, O> String run(Host host, Saga<I, O> saga, SagaHandler<I, O> handler, String row)
            throws EffectUnknownException {
        Plan plan = host.plan("saga", "{}");
        O value = null;
        try {
            value = handler.handle(new Steps(host, saga, plan), Json.read(row, saga.over().row()));
        } catch (Stopped stopped) {
            // A body that catches this can still return, so the plan decides below and not this exception.
        }
        while (plan.kind().equals("reverse")) {
            long commit = Json.read(plan.fields().get("handle"), long.class);
            Answer undone = host.settle(host.compensate(commit));
            plan.send("reversed", Json.object("answer", answer(undone)));
        }
        // The members of a result are in canonical order.
        var end = plan.fields();
        return switch (plan.kind()) {
            case "proceed" -> Json.object("status", "\"succeeded\"", "value", Json.write(value, saga.output()));
            case "compensated" ->
                Json.object(
                        "failed_action", end.get("failed_action"),
                        "reason", end.get("reason"),
                        "status", "\"compensated\"");
            case "blocked" ->
                Json.object(
                        "compensation", end.get("compensation"),
                        "failed_action", end.get("failed_action"),
                        "reason", end.get("reason"),
                        "status", "\"blocked\"");
            case "pause" -> throw new EffectUnknownException(Json.text(end.get("reason")));
            default -> throw new IllegalStateException("the core planned an unknown step: " + plan.kind());
        };
    }

    private record Steps(Host host, Saga<?, ?> saga, Plan plan) implements SagaContext {
        @Override
        public <T, R> R commit(Action<T, R> action, T target) {
            check();
            if (!saga.actions().contains(action)) {
                throw new IllegalArgumentException(saga + ": list " + action + " in commits");
            }
            long handle = host.declare(action, target);
            Answer answer = host.settle(handle);
            plan.send(
                    "committed",
                    Json.object(
                            "action", Json.quote(action.name()),
                            "handle", String.valueOf(handle),
                            "answer", answer(answer)));
            check();
            return Json.read(answer.getResult(), action.receipt());
        }

        private void check() {
            if (!plan.kind().equals("proceed")) {
                throw new Stopped();
            }
        }
    }

    private static String answer(Answer answer) {
        return switch (answer.getTerminalCase()) {
            case RESULT ->
                Json.object(
                        "acquired", String.valueOf(answer.getAcquired()), "result", Json.quote(answer.getResult()));
            case REFUSAL -> Json.object("refusal", Json.quote(answer.getRefusal()));
            case UNKNOWN -> Json.object("unknown", Json.quote(answer.getUnknown()));
            case TERMINAL_NOT_SET -> "{}";
        };
    }
}
