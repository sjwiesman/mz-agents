package com.materialize.workflows;

/**
 * Code that talks to the service behind an action. This is where I/O belongs.
 *
 * @param <T> the target
 * @param <R> the receipt
 */
@FunctionalInterface
public interface ActionHandler<T, R> {
    /**
     * Makes the change, or for a lookup finds out what became of it.
     *
     * <ul>
     *   <li>Return the receipt if it happened.
     *   <li>Throw {@link EffectRefusedException} only if it did not happen and never will.
     *   <li>Any other exception means that nobody knows. It is safe to let the exceptions of a client
     *       propagate, because the request is not sent again.
     * </ul>
     *
     * <p>It runs on a virtual thread of its own, which is interrupted once the timeout of the action has
     * passed or the worker closes. What it returns or throws after that does not count.
     *
     * @param request identifies the request
     * @param target what to do
     * @return the receipt
     * @throws Exception if there is no receipt
     */
    R handle(ActionContext request, T target) throws Exception;
}
