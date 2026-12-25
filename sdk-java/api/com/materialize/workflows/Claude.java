package com.materialize.workflows;

import java.io.IOException;
import java.net.URI;
import java.util.Map;
import java.util.Objects;
import java.util.function.Supplier;

/**
 * A Claude model with adaptive thinking, through the Messages API.
 *
 * {@snippet :
 * static final Claude CLAUDE = Claude.of("claude-opus-5-6");
 * static final Claude CAREFUL =
 *         Claude.builder("claude-opus-5-6").effort(Claude.Effort.HIGH).maxTokens(32_000).build();
 * }
 *
 * <p>A worker reads the key from the environment variable {@code ANTHROPIC_API_KEY} when it starts. A changed
 * setting changes the {@link #version}, which asks every question again.
 *
 * <p>The response arrives as a whole and not as a stream. Give the {@link Model} a timeout that a long answer
 * fits in.
 */
public final class Claude implements ModelAdapter {
    private static final URI ADDRESS = URI.create("https://api.anthropic.com/v1/messages");

    private final ProviderClient client;

    /** How much work the model puts into an answer. */
    public enum Effort {
        /** The least work. */
        LOW,
        /** The default. */
        MEDIUM,
        /** More work than the default. */
        HIGH,
        /** More work than high. */
        XHIGH,
        /** No limit but that of the tokens. */
        MAX
    }

    private Claude(Builder from) {
        client = new ProviderClient("anthropic", from.model, from.effort, from.maxTokens, from.transport);
    }

    /**
     * Uses a model with medium effort and at most 16,000 tokens for each turn.
     *
     * @param model the name of the model at the provider
     * @return the adapter
     */
    public static Claude of(String model) {
        return builder(model).build();
    }

    /**
     * Starts an adapter with other settings.
     *
     * @param model the name of the model at the provider
     * @return a builder
     */
    public static Builder builder(String model) {
        return new Builder(model);
    }

    @Override
    public String version() {
        return client.version();
    }

    @Override
    public long maxTokens() {
        return client.maxTokens();
    }

    @Override
    public void start() {
        client.start();
    }

    @Override
    public Measured<ModelReply> reply(ModelRequest request)
            throws IOException, InterruptedException, ObservationFailedException {
        return client.reply(request);
    }

    private static ModelTransport connect() {
        return new HttpTransport(
                ADDRESS,
                Map.of("anthropic-version", "2023-06-01", "x-api-key", HttpTransport.credential("ANTHROPIC_API_KEY")));
    }

    /** Collects the settings of a Claude model. */
    public static final class Builder {
        private final String model;
        private Effort effort = Effort.MEDIUM;
        private long maxTokens = 16_000;
        private Supplier<? extends ModelTransport> transport = Claude::connect;

        private Builder(String model) {
            this.model = model;
        }

        /**
         * Sets the effort. The default is {@link Effort#MEDIUM}.
         *
         * @param effort how much work to put into an answer
         * @return this builder
         */
        public Builder effort(Effort effort) {
            this.effort = Objects.requireNonNull(effort, "effort");
            return this;
        }

        /**
         * Limits one turn, including its thinking. The default is 16,000.
         *
         * @param tokens at least 1. A turn that needs more stops with {@link StopReason#TRUNCATED}
         * @return this builder
         */
        public Builder maxTokens(long tokens) {
            maxTokens = tokens;
            return this;
        }

        /**
         * Sends requests another way. The version stays the same.
         *
         * @param transport builds the transport. Only a worker calls it, so it can read credentials
         * @return this builder
         */
        public Builder transport(Supplier<? extends ModelTransport> transport) {
            this.transport = transport;
            return this;
        }

        /**
         * Checks the settings.
         *
         * @return the adapter
         * @throws IllegalArgumentException if the model is empty or the token limit is out of range
         */
        public Claude build() {
            return new Claude(this);
        }
    }
}
