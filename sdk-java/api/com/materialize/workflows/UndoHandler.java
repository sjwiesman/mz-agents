package com.materialize.workflows;

/**
 * Code that ends a hold which {@link WorkflowContext#maintain} asked for.
 *
 * @param <R> the receipt of the action
 */
@FunctionalInterface
public interface UndoHandler<R> {
    /**
     * Gives back what is held. The rules of {@link ActionHandler#handle} apply. Throw
     * {@link EffectRefusedException} only if the service refuses. The hold then stays and is not undone
     * again.
     *
     * @param request identifies this request, with the key of the action
     * @param receipt the latest receipt of the hold
     * @throws Exception if the hold has not ended
     */
    void handle(ActionContext request, R receipt) throws Exception;
}
