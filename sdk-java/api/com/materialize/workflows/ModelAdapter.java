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
     * Says how many tokens one turn can use at most, which rules see as {@link Turn#bound}. The default is
     * the size of the request in bytes, plus {@link #maxTokens}, plus room for what a provider adds.
     *
     * <p>Override it if the provider counts differently. This adapter has the model write each reply twice:
     *
     * {@snippet :
     * public long bound(ModelRequest request) {
     *     return ModelAdapter.super.bound(request) + maxTokens();
     * }
     * }
     *
     * <p>The rules of a turn can run again on any worker, so the result must depend only on the request and
     * on settings that {@link #version} names. Do no I/O, such as asking the provider to count, and read no
     * clock or other changing state. Do not use the client that {@link #start} builds, because this must
     * work before that. Turns can overlap, so it also has to be safe for use by several threads.
     *
     * <p>Only the rules of a model that is bound with {@link Application.ModelBinding#adapter} use it. An
     * exception fails the policy.
     *
     * @param request everything the model gets to see, as {@link #reply} gets it
     * @return the most tokens that the request and its reply can use, zero or more
     */
    default long bound(ModelRequest request) {
        return TokenBound.estimate(request.write(), maxTokens());
    }

    /**
     * Builds the client. Only a worker calls this, before it connects, so building an artifact needs no
     * credentials.
     *
     * @throws Exception if the adapter cannot be used, for example because a credential is missing
     */
    default void start() throws Exception {}
}
