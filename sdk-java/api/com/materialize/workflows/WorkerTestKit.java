package com.materialize.workflows;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;

/**
 * Runs one handler or one function of an {@link Application} in a test, without a runtime or a connection.
 *
 * <p>The code runs as it does in a {@link Worker}. The native core checks every value, grant and rule, and a
 * handler has its timeout. Only the runtime and its database are missing, so nothing is stored and no pool
 * runs out.
 *
 * <p>Call the handler of an action or observable with plain values:
 *
 * {@snippet :
 * var kit = WorkerTestKit.of(ShippingApp.application(new FakeCarrier()));
 *
 * assert kit.apply(BOOK, order).equals(new WorkerTestKit.Outcome.Returned<>("truck-7"));
 * assert kit.lookup(BOOK, lost).equals(new WorkerTestKit.Outcome.Unknown<>("not listed yet"));
 * }
 *
 * <p>A function reads rows and waits for receipts. A {@link Responder} supplies them:
 *
 * {@snippet :
 * var run = kit.answering(request -> switch (request) {
 *             case Request.Read(var view, var key) when view == RATES -> Reply.of(new Rate(4));
 *             case Request.Commit(var action, var target) when action == BOOK -> Reply.of("truck-7");
 *             default -> Reply.pending();
 *         })
 *         .run(SHIP, order);
 *
 * assert run.result().equals("truck-7/8");
 * assert run.requests().contains(new Request.Commit(BOOK, order));
 * }
 *
 * <p>The computes, loops and agents that a function calls run too, with the code that the application binds.
 * The handlers of actions, observables and models do not. The responder answers for them.
 *
 * <p>A kit is immutable, and one application can have several. It does not run the start hooks of the
 * application.
 */
public final class WorkerTestKit {
    private final Application app;
    private final byte[] artifact;
    private final long epoch;
    private final Responder responder;

    private WorkerTestKit(Application app, byte[] artifact, long epoch, Responder responder) {
        this.app = app;
        this.artifact = artifact;
        this.epoch = epoch;
        this.responder = responder;
    }

    /**
     * Prepares tests of an application. The time is one millisecond after the epoch, and every request of a
     * function stays pending.
     *
     * @param app the code to test
     * @return the kit
     * @throws IllegalArgumentException if the core refuses the declarations
     */
    public static WorkerTestKit of(Application app) {
        return new WorkerTestKit(app, app.definition().buildArtifact(), 1, _ -> Reply.pending());
    }

    /**
     * Sets the time that a function sees in {@link WorkflowContext#readAt} and
     * {@link WorkflowContext#sleepUntil}.
     *
     * @param time a time after the epoch, rounded up to a whole millisecond
     * @return another kit with this time
     * @throws IllegalArgumentException if the time is out of range
     */
    public WorkerTestKit at(Instant time) {
        long millis = Checks.epochMilliseconds("the time of a test", time);
        if (millis < 1) {
            throw new IllegalArgumentException("the time of a test is after the epoch, not " + time);
        }
        return new WorkerTestKit(app, artifact, millis, responder);
    }

    /**
     * Sets what answers the requests of a function.
     *
     * @param responder answers each distinct request
     * @return another kit with this responder
     */
    public WorkerTestKit answering(Responder responder) {
        return new WorkerTestKit(app, artifact, epoch, Objects.requireNonNull(responder, "responder"));
    }

    /**
     * Calls the handler that makes the change of an action. Its {@link ActionContext} has the key of the
     * target and a fixed ID and owner.
     *
     * @param action an action of the application that is not an allocation
     * @param target what to do
     * @param <T> the target
     * @param <R> the receipt
     * @return how the call ended
     * @throws IllegalArgumentException if the application does not have this definition
     * @throws IllegalStateException if the action has no such handler
     */
    public <T, R> Outcome<R> apply(Action<T, R> action, T target) {
        return change(action, target, TestRuntime.Change.APPLY, null);
    }

    /**
     * Calls the handler that changes a hold.
     *
     * @param action an updatable action of the application
     * @param target the new target
     * @param receipt the latest receipt
     * @param <T> the target
     * @param <R> the receipt
     * @return how the call ended
     * @throws IllegalArgumentException if the application does not have this definition
     * @throws IllegalStateException if the action has no such handler
     */
    public <T, R> Outcome<R> update(Action<T, R> action, T target, R receipt) {
        return change(action, target, TestRuntime.Change.UPDATE, Json.write(receipt, action.receipt()));
    }

    /**
     * Calls the handler that finds out what became of an unknown request.
     *
     * @param action an action of the application with a lookup
     * @param target the target of that request
     * @param <T> the target
     * @param <R> the receipt
     * @return how the call ended. It is unknown if the runtime would ask again
     * @throws IllegalArgumentException if the application does not have this definition
     * @throws IllegalStateException if the action has no such handler
     */
    public <T, R> Outcome<R> lookup(Action<T, R> action, T target) {
        return change(action, target, TestRuntime.Change.LOOKUP, null);
    }

    /**
     * Calls the handler that ends a hold.
     *
     * @param action an undoable action of the application
     * @param target the target of the hold. The handler gets only its key
     * @param receipt the receipt of the hold
     * @param <T> the target
     * @param <R> the receipt
     * @return how the call ended, with null for a result
     * @throws IllegalArgumentException if the application does not have this definition
     * @throws IllegalStateException if the action has no such handler
     */
    public <T, R> Outcome<Void> undo(Action<T, R> action, T target, R receipt) {
        own(action);
        return TestRuntime.change(
                app,
                artifact,
                action,
                Json.write(target, action.target()),
                TestRuntime.Change.UNDO,
                Json.write(receipt, action.receipt()),
                Void.class);
    }

    /**
     * Runs the reversal of a successful saga step. An undo handler can supply the reversal if the action
     * has no separate compensation handler.
     *
     * @param action the action that succeeded
     * @param target the original target
     * @param receipt the original receipt
     * @param <T> the target
     * @param <R> the receipt
     * @return how the reversal ended, with null for a result
     * @throws IllegalArgumentException if the application does not have this definition
     * @throws IllegalStateException if there is no reversal handler
     */
    public <T, R> Outcome<Void> compensate(Action<T, R> action, T target, R receipt) {
        own(action);
        return TestRuntime.compensate(app, artifact, action,
                Json.write(target, action.target()), Json.write(receipt, action.receipt()));
    }

    private <T, R> Outcome<R> change(Action<T, R> action, T target, TestRuntime.Change change, String receipt) {
        own(action);
        return TestRuntime.change(
                app, artifact, action, Json.write(target, action.target()), change, receipt, action.receipt());
    }

    /**
     * Calls the handler of an observable. Its rules do not run.
     *
     * {@snippet :
     * assert kit.observe(EXCHANGE_RATE, "XXX").equals(new WorkerTestKit.Outcome.Refused<>("no such currency"));
     * }
     *
     * @param observable an observable of the application
     * @param input the question
     * @param <I> the question
     * @param <R> the answer
     * @return how the call ended. It is refused after an {@link ObservationFailedException}
     * @throws IllegalArgumentException if the application does not have this definition
     * @throws IllegalStateException if the answer or its usage is invalid, which stops a worker
     */
    public <I, R> Outcome<R> observe(Observable<I, R> observable, I input) {
        own(observable);
        return TestRuntime.observe(
                app, artifact, observable, Json.writeArguments(input, observable.input()), observable.output());
    }

    /**
     * Runs a workflow for one row.
     *
     * @param workflow a workflow of the application
     * @param row the row that starts it
     * @param <I> the row
     * @param <O> the result
     * @return how the run ended and what it asked for
     * @throws IllegalArgumentException if the application does not have this definition or a reply does not
     *     fit its request
     * @throws IllegalStateException if a function threw an exception, which is the cause
     */
    public <I, O> Run<O> run(Workflow<I, O> workflow, I row) {
        own(workflow);
        return function(workflow, Json.write(row, workflow.over().row()))
                .run(end -> Json.read(end, workflow.output()));
    }

    /**
     * Runs a compute.
     *
     * @param compute a compute of the application
     * @param input the question
     * @param <I> the input
     * @param <O> the answer
     * @return how the run ended and what it asked for
     * @throws IllegalArgumentException if the application does not have this definition or a reply does not
     *     fit its request
     * @throws IllegalStateException if a function threw an exception, which is the cause
     */
    public <I, O> Run<O> run(Compute<I, O> compute, I input) {
        own(compute);
        return function(compute, Json.writeArguments(input, compute.input()))
                .run(end -> Json.read(end, compute.output()));
    }

    /**
     * Runs a saga for one row. After a refused step it asks for a {@link Request.Reversal} of each earlier
     * one.
     *
     * @param saga a saga of the application
     * @param row the row that starts it
     * @param <I> the row
     * @param <O> the result if every step goes through
     * @return how the run ended and what it asked for
     * @throws IllegalArgumentException if the application does not have this definition or a reply does not
     *     fit its request
     * @throws IllegalStateException if a function threw an exception, which is the cause
     */
    public <I, O> Run<SagaResult<O>> run(Saga<I, O> saga, I row) {
        own(saga);
        return function(saga, Json.write(row, saga.over().row())).run(end -> SagaResults.read(end, saga.output()));
    }

    /**
     * Runs an agent over a view for one row. Each turn of its model is a {@link Request.Question}. To test an
     * agent with a case, run a workflow that uses it.
     *
     * @param agent an agent over a view of the application
     * @param row the row that starts it
     * @param <C> the row
     * @param <O> the final answer
     * @return how the run ended and what it asked for
     * @throws IllegalArgumentException if the application does not have this definition, the agent works on a
     *     case or a reply does not fit its request
     * @throws IllegalStateException if a function threw an exception, which is the cause
     */
    public <C, O> Run<AgentRun<O>> run(Agent<C, O> agent, C row) {
        own(agent);
        if (agent.over().isEmpty()) {
            throw new IllegalArgumentException(agent + ": it works on a case, so run a workflow that uses it");
        }
        return function(agent, Json.write(row, agent.subject())).run(end -> AgentRuns.read(end, agent.output()));
    }

    /**
     * Runs a decision for one row. The result is its proposal, because only the runtime can apply the rules
     * and wait for a review.
     *
     * {@snippet :
     * assert kit.run(CLAIM, request).result().equals(Proposal.of("won").otherwise("lost"));
     * }
     *
     * @param decision a decision of the application
     * @param row the row to decide
     * @param <I> the row
     * @param <O> the result
     * @return how the run ended and what it asked for
     * @throws IllegalArgumentException if the application does not have this definition or a reply does not
     *     fit its request
     * @throws IllegalStateException if the handler or the policy threw an exception, which is the cause
     */
    public <I, O> Run<Proposal<O>> run(Decision<I, O> decision, I row) {
        own(decision);
        return function(decision, Json.write(row, decision.over().row())).decide(decision);
    }

    private TestRuntime.Function function(Definition function, String arguments) {
        return new TestRuntime.Function(app, artifact, epoch, responder, function.name(), arguments);
    }

    private void own(Definition definition) {
        if (!app.definition().contains(definition)) {
            throw new IllegalArgumentException(app.definition() + ": this " + definition
                    + " is not part of it. Use the constant that it declares");
        }
    }

    /**
     * How the handler of an action or observable ended, as the runtime hears of it. An exception that says
     * nothing about the outcome makes it unknown, and so does a timeout. The log has the exception.
     *
     * @param <R> the receipt or the answer
     */
    public sealed interface Outcome<R> {
        /**
         * The handler returned.
         *
         * @param result the receipt or the answer, which is null only if its type is {@code Void} or
         *     {@code Object}
         * @param usage what the call used, if the handler is measured and reported it
         * @param <R> the receipt or the answer
         */
        record Returned<R>(R result, OptionalLong usage) implements Outcome<R> {
            /**
             * A result without a usage.
             *
             * @param result the receipt or the answer
             */
            public Returned(R result) {
                this(result, OptionalLong.empty());
            }
        }

        /**
         * Nothing happened and nothing will, or an observable has no answer.
         *
         * @param reason why
         * @param <R> the receipt or the answer
         */
        record Refused<R>(String reason) implements Outcome<R> {}

        /**
         * Nothing happened, but a later attempt may work.
         *
         * @param reason why
         * @param <R> the receipt or the answer
         */
        record Retryable<R>(String reason) implements Outcome<R> {}

        /**
         * Nobody knows whether it happened.
         *
         * @param reason what is known
         * @param <R> the receipt or the answer
         */
        record Unknown<R>(String reason) implements Outcome<R> {}
    }

    /** Stands in for the runtime while a function runs. */
    @FunctionalInterface
    public interface Responder {
        /**
         * Answers one request. The kit asks once for each distinct request of a run, when the function reads
         * or waits. An exception ends the run, and the function cannot catch it. The caller of the run gets an
         * unchecked exception as it is, and any other as the cause of an {@link IllegalStateException}.
         *
         * @param request what the function waits for
         * @return the reply
         * @throws Exception to fail the test
         */
        Reply answer(Request request) throws Exception;
    }

    /** Something that a function asked the runtime for. */
    public sealed interface Request {
        /**
         * It read a row or the result of another function.
         *
         * @param source the view or function
         * @param key the key of the row
         */
        record Read(Definition source, String key) implements Request {}

        /**
         * It committed an action.
         *
         * @param action the action
         * @param target what to do
         */
        record Commit(Action<?, ?> action, Object target) implements Request {}

        /**
         * It holds something with {@link WorkflowContext#maintain}.
         *
         * @param action the action
         * @param target what to hold
         * @param promoteAfter when the hold becomes permanent, if ever
         */
        record Hold(Action<?, ?> action, Object target, Optional<Duration> promoteAfter) implements Request {}

        /**
         * A saga reverses a step.
         *
         * @param action the action of that step
         * @param target the target of that step
         */
        record Reversal(Action<?, ?> action, Object target) implements Request {}

        /**
         * It waited for an observable or a model.
         *
         * @param source the {@link Observable} or {@link Model}
         * @param input the input of the observable, or the {@link ModelRequest}
         */
        record Question(Definition source, Object input) implements Request {}
    }

    /** What a {@link Responder} says about a request. */
    public static final class Reply {
        enum Kind {
            VALUE,
            JSON,
            ABSENT,
            PENDING,
            REFUSED,
            UNKNOWN
        }

        private final Kind kind;
        private final Object content;

        private Reply(Kind kind, Object content) {
            this.kind = kind;
            this.content = content;
        }

        Kind kind() {
            return kind;
        }

        Object content() {
            return content;
        }

        /**
         * Gives a row, a result, a receipt or an answer. For a model that is a {@link ModelReply}.
         *
         * @param value a value of the type that the request has. It is null for a {@link Request.Reversal}
         *     and for the type {@code Void}
         * @return the reply
         */
        public static Reply of(Object value) {
            return new Reply(Kind.VALUE, value);
        }

        /**
         * Gives a value as JSON. The result of a {@link Saga} or {@link Agent} has no other form.
         *
         * {@snippet :
         * Reply.json("""
         *         {"status": "succeeded", "value": "receipt-1"}""");
         * }
         *
         * @param json one JSON value in any spelling
         * @return the reply
         */
        public static Reply json(String json) {
            return new Reply(Kind.JSON, Objects.requireNonNull(json, "json"));
        }

        /**
         * Says that there is no row, for a {@link Request.Read}.
         *
         * @return the reply
         */
        public static Reply absent() {
            return new Reply(Kind.ABSENT, null);
        }

        /**
         * Gives no answer yet. The run ends there.
         *
         * @return the reply
         */
        public static Reply pending() {
            return new Reply(Kind.PENDING, null);
        }

        /**
         * Refuses an action, or says that an observable or model has no answer. It does not fit a read.
         *
         * @param reason why
         * @return the reply
         */
        public static Reply refused(String reason) {
            return new Reply(Kind.REFUSED, Objects.requireNonNull(reason, "reason"));
        }

        /**
         * Says that nobody knows whether an action happened. It does not fit a read.
         *
         * @param reason what is known
         * @return the reply
         */
        public static Reply unknown(String reason) {
            return new Reply(Kind.UNKNOWN, Objects.requireNonNull(reason, "reason"));
        }

        @Override
        public String toString() {
            return kind + (content == null ? "" : " " + content);
        }
    }

    /**
     * One run of a function.
     *
     * @param end how it ended
     * @param requests each distinct request, in the order in which the function first made it. That includes
     *     requests for actions that it did not wait for
     * @param <O> the result
     */
    public record Run<O>(End<O> end, List<Request> requests) {
        /** Copies the requests. */
        public Run {
            Objects.requireNonNull(end, "end");
            requests = List.copyOf(requests);
        }

        /**
         * Returns the result of a run that finished.
         *
         * @return the result
         * @throws IllegalStateException if it did not finish. The message has the end and the requests
         */
        public O result() {
            if (end instanceof End.Finished<O>(var result)) {
                return result;
            }
            throw new IllegalStateException("the function did not finish: " + end + " after " + requests);
        }
    }

    /**
     * How a run ended. Except after {@link Finished}, the runtime would run the function again from the top
     * later.
     *
     * @param <O> the result
     */
    public sealed interface End<O> {
        /**
         * The function returned.
         *
         * @param result what it returned
         * @param <O> the result
         */
        record Finished<O>(O result) implements End<O> {}

        /**
         * A reply was pending, or the function needs a row that does not exist.
         *
         * @param missing the read whose row the function waits for with {@link Lookup#orElseWait}, or empty if
         *     it waits for something else
         * @param <O> the result
         */
        record Waiting<O>(Optional<Request.Read> missing) implements End<O> {
            /** A reply was pending. */
            public Waiting() {
                this(Optional.empty());
            }
        }

        /**
         * The function or something it called sleeps. Run it again {@linkplain WorkerTestKit#at at} that time
         * to see what it does then.
         *
         * @param until when it goes on
         * @param <O> the result
         */
        record Sleeping<O>(Instant until) implements End<O> {}

        /**
         * An {@link EffectUnknownException} left the function or something it called.
         *
         * @param <O> the result
         */
        record Paused<O>() implements End<O> {}
    }
}
