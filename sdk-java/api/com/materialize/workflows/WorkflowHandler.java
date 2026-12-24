package com.materialize.workflows;

/**
 * The code of a workflow or compute.
 *
 * <p>The only checked exception that can leave it is an unknown outcome. So the compiler asks for a
 * fallback after a refusal, and rejects I/O that throws {@code IOException}. See {@link WorkflowContext}
 * for what must hold when it runs again.
 *
 * @param <I> the input
 * @param <O> the result
 */
@FunctionalInterface
public interface WorkflowHandler<I, O> {
    /**
     * Computes the result.
     *
     * @param ctx everything the handler can use
     * @param input the row of a workflow or the question of a compute
     * @return the result
     * @throws EffectUnknownException to pause until the outcome is known
     */
    O handle(WorkflowContext ctx, I input) throws EffectUnknownException;
}
