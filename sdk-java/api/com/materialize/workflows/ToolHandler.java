package com.materialize.workflows;

/**
 * The code of a {@link Tool} in one agent. It runs inside a workflow and can run again at any time, so keep
 * it deterministic and leave I/O to actions.
 *
 * @param <C> the case that the agent works on
 * @param <A> the arguments that the model writes
 * @param <R> the result
 */
@FunctionalInterface
public interface ToolHandler<C, A, R> {
    /**
     * Runs one call.
     *
     * <p>The model hears the result, the message of a {@link ToolException} and the reason of a refused
     * action. It is always told if nobody knows whether an action happened. Of any other exception it learns
     * only the type, and the log has the rest.
     *
     * @param ctx only what the tool lists. A tool that proposes can use nothing
     * @param subject the case of this run. The model did not write it, so check the arguments against it
     * @param arguments what the model wrote, already checked against the type
     * @return the result, or the target to propose
     * @throws Exception if the call fails
     */
    R run(WorkflowContext ctx, C subject, A arguments) throws Exception;
}
