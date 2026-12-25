package com.materialize.workflows;

/**
 * Connects a model provider. {@link Claude} and {@link OpenAI} are ready to use, and {@link Scripted} is for
 * tests.
 *
 * {@snippet :
 * static final Claude CLAUDE = Claude.of("claude-opus-5-6");
 * static final Model MODEL = Model.builder("model", CLAUDE).build();
 * // When binding the application, use app.bind(MODEL).adapter(CLAUDE).
 * }
 *
 * <p>An adapter holds settings and never a conversation, because any worker can take the next turn. Turns
 * can overlap, so {@link #reply} has to be safe for use by several threads.
 */
public interface ModelAdapter extends MeasuredModelHandler {
    /**
     * Names every setting that changes answers. A new version asks every question again. It has no
     * credentials, and reading it needs none.
     *
     * @return the version of the {@link Model}
     */
    String version();

    /**
     * Says how many tokens one reply can have, for rules that estimate what a turn uses at most.
     *
     * @return the limit, or zero if the adapter has none
     */
    default long maxTokens() {
        return 0;
    }

    /**
     * Builds the client. Only a worker calls this, before it connects, so building an artifact needs no
     * credentials.
     *
     * @throws Exception if the adapter cannot be used, for example because a credential is missing
     */
    default void start() throws Exception {}
}
