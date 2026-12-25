package com.materialize.workflows;

/** A {@link ModelHandler} that can report how many tokens the turn used. */
@FunctionalInterface
public interface MeasuredModelHandler {
    /**
     * Asks the provider for one turn. The rules of {@link ModelHandler#reply} apply.
     *
     * @param request everything the model gets to see
     * @return its turn and the tokens that the provider counted, or {@link Measured#unreported} if it
     *     counted none
     * @throws EffectRefusedException if asking again cannot help. The run then stops with
     *     {@link StopReason#FAILED}
     * @throws Exception if there is no reply
     */
    Measured<ModelReply> reply(ModelRequest request) throws Exception;
}
