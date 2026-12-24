package com.materialize.workflows;

/**
 * An action <b>may or may not have happened</b>, for example because its request timed out.
 *
 * <p>Let it propagate out of a workflow, which then pauses at that call until the outcome is known. Catch
 * it only to return an interim result. Never ask for the same work under another key.
 *
 * <p>In a lookup, throw it if the service cannot tell yet. The lookup is then tried again.
 */
public final class EffectUnknownException extends Exception {
    private static final long serialVersionUID = 1L;

    /**
     * Creates an unknown outcome.
     *
     * @param reason what is known so far. Do not put secrets in it
     */
    public EffectUnknownException(String reason) {
        super(reason);
    }

    /**
     * Creates an unknown outcome from the error of a client library.
     *
     * @param reason what is known so far. Do not put secrets in it
     * @param cause the original exception, which stays in this process
     */
    public EffectUnknownException(String reason, Throwable cause) {
        super(reason, cause);
    }
}
