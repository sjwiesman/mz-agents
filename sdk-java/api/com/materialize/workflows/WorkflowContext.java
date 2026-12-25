package com.materialize.workflows;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;

/**
 * What a workflow or compute can do. The host of a worker supplies it for one invocation.
 *
 * <p><b>The handler can run again from the top at any time</b>, for example when a receipt arrives or a
 * row it read changes. Keep it deterministic. Do not use the system clock, random numbers, files or the
 * network in it. All I/O belongs in the handler of an action, and time comes from {@link #readAt}.
 *
 * <p>An operation that has to wait can end the invocation by unwinding the handler. Code in
 * {@code finally} runs then, so it must not depend on the handler having finished. Do not catch
 * {@code Throwable}.
 */
public interface WorkflowContext extends ReadContext {
    /**
     * Reads the current result of a workflow for one row. The handler runs again when the result changes.
     * If the row is there and has no result yet, the invocation ends here and goes on once it has one.
     *
     * @param workflow a workflow that the definition lists in reads
     * @param key the key of its row
     * @param <R> the result
     * @return the result, or empty if there is no such row or the result is null
     */
    <R> Optional<R> read(Workflow<?, R> workflow, String key);

    /**
     * Reads how a saga ended for one row. Like {@link #read(Workflow, String)}, it follows changes and waits
     * for a result that is not there yet.
     *
     * {@snippet :
     * String state = switch (ctx.read(SELL, order.id()).orElseThrow()) {
     *     case SagaResult.Succeeded<String>(var receipt) -> "sold: " + receipt;
     *     case SagaResult.Compensated<String>(var action, var reason) -> action + " refused: " + reason;
     *     case SagaResult.Blocked<String> blocked -> "needs a person: " + blocked.compensation();
     * };
     * }
     *
     * @param saga a saga that the definition lists in reads
     * @param key the key of its row
     * @param <R> the result if every step went through
     * @return how it ended, or empty if there is no such row
     */
    <R> Optional<SagaResult<R>> read(Saga<?, R> saga, String key);

    /**
     * Reads how the run of an agent over a view ended for one row. Like {@link #read(Workflow, String)}, it
     * follows changes and waits for a run that has not ended yet.
     *
     * @param agent an agent over a view that the definition lists in reads
     * @param key the key of its row
     * @param <R> the final answer
     * @return how the run ended, or empty if there is no such row
     * @throws IllegalArgumentException if the agent works on a case. Use {@link #run} for that
     */
    <R> Optional<AgentRun<R>> read(Agent<?, R> agent, String key);

    /**
     * Asks a compute for its current answer. An equal question shares the answer, so the compute may not
     * run at all.
     *
     * @param compute a compute that the definition lists in calls
     * @param input the question
     * @param <I> the input
     * @param <O> the answer
     * @return the answer
     */
    <I, O> O call(Compute<I, O> compute, I input);

    /**
     * Asks an outside service a question that changes nothing. The question goes out once something waits
     * for the answer, so one that nobody awaits is never asked.
     *
     * {@snippet :
     * long cents = ctx.call(EXCHANGE_RATE, "EUR").await();
     * }
     *
     * <p>Equal questions of one row share an answer. If the service has none to give, the await throws an
     * {@link ObservationFailedException}.
     *
     * @param observable an observable that the definition lists in observes
     * @param input the question
     * @param <I> the question
     * @param <R> the answer
     * @return a handle for the answer
     */
    <I, R> Effect<R> call(Observable<I, R> observable, I input);

    /**
     * Asks a compute once and keeps its first answer for this row. Later changes to what the compute read
     * do not reach the caller. Use {@link #call(Compute, Object)} to follow them.
     *
     * {@snippet :
     * long agreed = ctx.freeze(QUOTE, order);
     * }
     *
     * <p>The answer belongs to this exact input. To ask again, put a revision in the input.
     *
     * @param compute a compute that the definition lists in calls, and that commits and holds no action
     * @param input the question
     * @param <I> the input
     * @param <O> the answer
     * @return the first answer
     * @throws IllegalStateException if the compute can commit or hold an action
     */
    <I, O> O freeze(Compute<I, O> compute, I input);

    /**
     * Runs an agent once and keeps how that run ended for this row. Later changes to what its tools read do
     * not reach the caller. Use {@link #run} to follow them.
     *
     * <p>The run belongs to this exact case and prompt. To run it again, put a revision in either.
     *
     * @param agent an agent that the definition lists in agents, and whose tools commit and hold no action
     * @param subject the case, which the tools get
     * @param prompt what the model reads about it
     * @param <C> the case
     * @param <O> the final answer
     * @return how the first run ended
     * @throws IllegalArgumentException if the agent works on a view. Use {@link #read(Agent, String)} for that
     * @throws IllegalStateException if a tool of the agent can commit or hold an action
     */
    <C, O> AgentRun<O> freeze(Agent<C, O> agent, C subject, String prompt);

    /**
     * Runs a loop until a step stops it.
     *
     * {@snippet :
     * long crates = ctx.loop(PACK, 0L, order);
     * }
     *
     * @param loop a loop that the definition lists in loops
     * @param initial the state that the first step gets
     * @param input the input of every step
     * @param <S> the state
     * @param <I> the input
     * @return the state that the last step returned
     */
    <S, I> S loop(Loop<S, I> loop, S initial, I input);

    /**
     * Runs an agent until it answers or stops.
     *
     * {@snippet :
     * var advice = ctx.run(ADVISOR, order, "Advise on order " + order.id()).output();
     * }
     *
     * @param agent an agent that the definition lists in agents
     * @param subject the case, which the tools get
     * @param prompt what the model reads about it
     * @param <C> the case
     * @param <O> the final answer
     * @return how the run ended
     * @throws IllegalArgumentException if the agent works on a view. Use {@link #read(Agent, String)} for that
     */
    <C, O> AgentRun<O> run(Agent<C, O> agent, C subject, String prompt);

    /**
     * Asks for an action once, for good. A repeat of the same request, also from a later run of this
     * handler, is the same request.
     *
     * <p>This only declares the request, and a worker calls the service separately. To make independent
     * requests at once, commit all of them and pass them to {@link #awaitAll(List)}.
     *
     * @param action an action that the definition lists in commits
     * @param target what to do
     * @param <T> the target
     * @param <R> the receipt
     * @return a handle for the receipt
     */
    <T, R> Effect<R> commit(Action<T, R> action, T target);

    /**
     * Holds something for as long as the workflow asks for it. The hold is undone once a later run no longer
     * asks, or the row leaves the view. Use {@link #commit} for something that must stay.
     *
     * {@snippet :
     * String seat = ctx.maintain(RESERVE, request).await();
     * }
     *
     * <p>If the target changes under the same key, an {@linkplain Action.Builder#updatable() updatable}
     * action changes the hold. An allocation moves the difference when it fits. Otherwise the old hold
     * stays and the workflow waits. It also waits while another row holds the key.
     *
     * @param action an action that the definition lists in maintains
     * @param target what to hold
     * @param <T> the target
     * @param <R> the receipt
     * @return a handle for the receipt
     */
    <T, R> Effect<R> maintain(Action<T, R> action, T target);

    /**
     * Holds something like {@link #maintain(Action, Object)}, and makes the hold permanent after a while.
     * The time counts from when the hold began. The receipt is there as soon as it is held.
     *
     * @param action an action that the definition lists in both maintains and commits
     * @param target what to hold
     * @param promoteAfter how long it can still be undone, in whole milliseconds
     * @param <T> the target
     * @param <R> the receipt
     * @return a handle for the receipt
     * @throws IllegalStateException if the definition does not list the action in both
     */
    <T, R> Effect<R> maintain(Action<T, R> action, T target, Duration promoteAfter);

    /**
     * Waits for several requests together. If a receipt is not there yet, the invocation ends here and the
     * handler later runs again from the top.
     *
     * {@snippet :
     * var first = ctx.commit(BOOK, outbound);
     * var second = ctx.commit(BOOK, inbound);
     * List<String> trucks = ctx.awaitAll(List.of(first, second));
     * }
     *
     * <p>The requests stay independent. If one is refused, the others still go ahead. Await each one
     * afterwards to see its own outcome. If their types differ, use {@link #awaitAll(Effect...)}.
     *
     * @param effects requests that this invocation has made
     * @param <R> the receipt
     * @return an unmodifiable list of the receipts, in the order of the requests
     * @throws EffectRefusedException if a request was refused. It says nothing about the other requests
     * @throws EffectUnknownException if nobody knows whether one of them happened. Let it propagate
     * @throws IllegalArgumentException if an effect is not from this invocation
     */
    <R> List<R> awaitAll(List<? extends Effect<? extends R>> effects)
            throws EffectRefusedException, EffectUnknownException;

    /**
     * Waits for actions and observations of any types together. After that, {@link Effect#await} returns
     * each result with its own type and does not wait again.
     *
     * {@snippet :
     * var rate = ctx.call(EXCHANGE_RATE, "EUR");
     * var truck = ctx.commit(BOOK, order);
     * ctx.awaitAll(rate, truck);
     * return truck.await() + " for " + rate.await();
     * }
     *
     * <p>Like {@link #awaitAll(List)} it reports the first failure in the order of the arguments, once all
     * of them have an outcome. {@link #outcome} shows the others.
     *
     * @param effects requests that this invocation has made
     * @throws EffectRefusedException if a request was refused. For an observation it is an
     *     {@link ObservationFailedException}
     * @throws EffectUnknownException if nobody knows whether one of them happened. Let it propagate
     * @throws IllegalArgumentException if an effect is not from this invocation
     */
    void awaitAll(Effect<?>... effects) throws EffectRefusedException, EffectUnknownException;

    /**
     * Shows how a request ended, without waiting for it and without an exception. Use it once a wait for
     * several requests has failed.
     *
     * {@snippet :
     * try {
     *     ctx.awaitAll(outbound, inbound);
     *     return "booked";
     * } catch (EffectRefusedException refused) {
     *     return ctx.outcome(outbound).orElseThrow() instanceof Effect.Returned<String> ? "one way" : "none";
     * }
     * }
     *
     * <p>It does not replace {@link Effect#await}. Only that lets an unknown outcome pause the workflow.
     *
     * @param effect a request that this invocation has made
     * @param <R> the receipt or the answer
     * @return the outcome, or empty if this invocation has not waited for it
     * @throws IllegalArgumentException if the effect is not from this invocation
     */
    <R> Optional<Effect.Outcome<R>> outcome(Effect<R> effect);

    /**
     * Returns the time of this invocation. It is the same throughout the invocation, and a later one can
     * see a later time.
     *
     * <p>The passing of time alone does not run the handler again. Use {@link #sleepUntil} for that.
     *
     * @return the time in whole milliseconds
     */
    Instant readAt();

    /**
     * Goes on at a time. Until then the invocation ends here, and the handler later runs again from the
     * top. What it asked for before this call starts now.
     *
     * {@snippet :
     * ctx.sleepUntil(order.expiresAt());
     * ctx.commit(REMIND, order.id());
     * }
     *
     * <p>Take the time from the input or a row. A time computed from {@link #readAt} moves with every run,
     * so the handler would never get past it.
     *
     * @param time when to go on, rounded up to a whole millisecond. It returns at once if this has passed
     * @throws IllegalArgumentException if the time is out of range
     */
    void sleepUntil(Instant time);
}
