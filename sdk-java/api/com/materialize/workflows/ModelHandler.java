package com.materialize.workflows;

/** Code that asks a model provider. It does I/O on a virtual thread of its own, like an {@link ActionHandler}. */
@FunctionalInterface
public interface ModelHandler {
    /**
     * Asks the provider for one turn. It keeps no conversation, because any worker can take the next turn.
     *
     * @param request everything the model gets to see
     * @return its turn
     * @throws EffectRefusedException if asking again cannot help. The run then stops with
     *     {@link StopReason#FAILED}
     * @throws Exception if there is no reply. Retry a failure that can pass before throwing it
     */
    ModelReply reply(ModelRequest request) throws Exception;
}
