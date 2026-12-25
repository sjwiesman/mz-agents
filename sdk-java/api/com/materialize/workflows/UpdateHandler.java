package com.materialize.workflows;

/**
 * Code that changes a hold when its target changes and its key does not.
 *
 * @param <T> the target
 * @param <R> the receipt
 */
@FunctionalInterface
public interface UpdateHandler<T, R> {
    /**
     * Changes what is held. The rules of {@link ActionHandler#handle} apply. If the service refuses, the old
     * hold stays.
     *
     * @param request identifies this request, with the key of the action
     * @param receipt the latest receipt of the hold
     * @param target what to hold from now on
     * @return the new receipt
     * @throws Exception if there is no new receipt
     */
    R handle(ActionContext request, R receipt, T target) throws Exception;
}
