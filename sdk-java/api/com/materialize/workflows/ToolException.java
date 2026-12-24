package com.materialize.workflows;

/**
 * Tells the model why its call cannot work. The run goes on.
 *
 * {@snippet :
 * throw new ToolException("There is no zone " + zone + ".");
 * }
 *
 * <p>The model reads the message. {@link WorkflowContext#commit} throws it in a tool if the run cannot make
 * the request, for example because it already asked for that key with another target.
 */
public final class ToolException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    /**
     * Creates an answer for the model.
     *
     * @param message what the model reads
     */
    public ToolException(String message) {
        super(message);
    }
}
