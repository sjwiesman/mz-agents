package com.materialize.workflows;

/**
 * An action was refused, and <b>nothing happened</b>.
 *
 * <p>A workflow must catch it and return a result, such as a fallback. In the handler of an action, throw
 * it only if the service refused for certain. After a timeout or a lost connection the service may have
 * done the work, so let those exceptions propagate.
 *
 * <p>It shares only {@code Exception} with {@link EffectUnknownException}. A fallback in
 * {@code catch (Exception e)} would run for both and could do the work twice.
 */
public sealed class EffectRefusedException extends Exception permits ObservationFailedException {
    private static final long serialVersionUID = 1L;

    /**
     * Creates a refusal.
     *
     * @param reason why, for the workflow and the operation history. Do not put secrets in it
     */
    public EffectRefusedException(String reason) {
        super(reason);
    }

    /**
     * Creates a refusal from the answer of a client library.
     *
     * @param reason why, for the workflow and the operation history. Do not put secrets in it
     * @param cause the original exception, which stays in this process
     */
    public EffectRefusedException(String reason, Throwable cause) {
        super(reason, cause);
    }
}
