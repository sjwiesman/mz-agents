package com.materialize.workflows;

/**
 * The service turned this attempt away and <b>did nothing</b>, but may accept a later one.
 *
 * <p>Throw it in a handler only if it is certain that nothing happened. After a timeout or a lost
 * connection the service may have done the work, so let those exceptions propagate. A lookup that throws it
 * is asked again, like one that throws {@link EffectUnknownException}.
 */
public final class RetryableException extends Exception {
    private static final long serialVersionUID = 1L;

    /**
     * Creates a failure that can pass.
     *
     * @param reason why, for the operation history. Do not put secrets in it
     */
    public RetryableException(String reason) {
        super(reason);
    }

    /**
     * Creates a failure that can pass from the error of a client library.
     *
     * @param reason why, for the operation history. Do not put secrets in it
     * @param cause the original exception, which stays in this process
     */
    public RetryableException(String reason, Throwable cause) {
        super(reason, cause);
    }
}
