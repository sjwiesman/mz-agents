package com.materialize.workflows;

/**
 * An {@link UpdateHandler} that can report what the call used.
 *
 * @param <T> the target
 * @param <R> the receipt
 */
@FunctionalInterface
public interface MeasuredUpdateHandler<T, R> {
    /**
     * Changes what is held. The rules of {@link UpdateHandler#handle} apply.
     *
     * @param request identifies this request, with the key of the action
     * @param receipt the latest receipt of the hold
     * @param target what to hold from now on
     * @return the new receipt and its usage, or {@link Measured#unreported} if the service did not say
     * @throws Exception if there is no new receipt
     */
    Measured<R> handle(ActionContext request, R receipt, T target) throws Exception;
}
