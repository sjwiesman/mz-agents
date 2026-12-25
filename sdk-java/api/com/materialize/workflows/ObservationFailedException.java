package com.materialize.workflows;

/**
 * An {@link Observable} has no answer to give, for example because the thing does not exist.
 *
 * <p>Throw it in the handler of an observable. The await in the workflow throws it too, and the workflow
 * can catch it. The answer is kept like any other, so asking again gives the same failure until its time to
 * live ends.
 */
public final class ObservationFailedException extends EffectRefusedException {
    private static final long serialVersionUID = 1L;

    /**
     * Creates a failure.
     *
     * @param reason why, for the workflow and the operation history. Do not put secrets in it
     */
    public ObservationFailedException(String reason) {
        super(reason);
    }

    /**
     * Creates a failure from the answer of a client library.
     *
     * @param reason why, for the workflow and the operation history. Do not put secrets in it
     * @param cause the original exception, which stays in this process
     */
    public ObservationFailedException(String reason, Throwable cause) {
        super(reason, cause);
    }
}
