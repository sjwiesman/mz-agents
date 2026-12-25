package com.materialize.workflows;

import com.materialize.workflows.internal.host.Answer;
import com.materialize.workflows.internal.host.Left;
import com.materialize.workflows.internal.host.Remembered;
import java.util.Map;
import java.util.Optional;
import mz_workflows_contracts.ApplicationOuterClass.Function;

/** What the code behind loops, sagas and agents can do beyond a {@link WorkflowContext}. Text is JSON. */
interface Host extends WorkflowContext {
    /** The core refused an operation because of a mistake in the application. A tool must not hide it. */
    final class Misuse extends IllegalStateException {
        private static final long serialVersionUID = 1L;

        Misuse(String message) {
            super(message);
        }
    }

    /** Starts a plan of the core. */
    Plan plan(String machine, String start);

    /** Calls a function by name, as {@link #call(Compute, Object)} does. */
    String invoke(String function, String arguments);

    /** Commits an action and returns the handle. */
    <T> long declare(Action<T, ?> action, T target);

    /** Reverses a commit that this invocation acquired and returns the handle of the reversal. */
    long compensate(long handle);

    /** Waits for a request and returns its outcome, whatever it is. */
    Answer settle(long handle);

    /** Waits for a request and returns its receipt or answer, as {@link Effect#await} does. */
    <R> R await(long handle, Class<R> receipt) throws EffectRefusedException, EffectUnknownException;

    /** Shows how a request ended, as {@link Effect#outcome} does. */
    <R> Optional<Effect.Outcome<R>> outcome(long handle, Class<R> receipt);

    /** Asks a model and waits for its reply. */
    String observe(String name, String arguments) throws EffectRefusedException, EffectUnknownException;

    /** Holds this invocation to the grants of a tool. The effects are those of the whole run so far. */
    void enter(Function tool, Map<String, Remembered> effects);

    /** Waits for everything the tool asked for, and gives the invocation its own grants back. */
    Left leave();
}
