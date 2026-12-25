package com.materialize.workflows;

import java.io.IOException;
import java.net.URI;
import java.util.Map;
import java.util.Objects;
import java.util.function.Supplier;

/**
 * An OpenAI model, through the Responses API. The provider stores nothing. The request is the whole context,
 * with the encrypted reasoning of past turns.
 *
 * {@snippet :
 * static final OpenAI GPT = OpenAI.of("gpt-5.2");
 * static final OpenAI CAREFUL =
 *         OpenAI.builder("gpt-5.2").effort(OpenAI.Effort.HIGH).maxTokens(32_000).build();
 * }
 *
 * <p>A worker reads the key from the environment variable {@code OPENAI_API_KEY} when it starts. A changed
 * setting changes the {@link #version}, which asks every question again.
 *
 * <p>The response arrives as a whole and not as a stream. Give the {@link Model} a timeout that a long answer
 * fits in.
 */
public final class OpenAI implements ModelAdapter {
    private static final URI ADDRESS = URI.create("https://api.openai.com/v1/responses");

    private final ProviderClient client;

    /** How much a reasoning model thinks before it answers. */
    public enum Effort {
        /** No reasoning. */
        NONE,
        /** The least reasoning. */
        MINIMAL,
        /** Little reasoning. */
        LOW,
        /** Some reasoning. */
        MEDIUM,
        /** Much reasoning. */
        HIGH,
        /** The most reasoning. */
        XHIGH
    }

    private OpenAI(Builder from) {
        client = new ProviderClient("openai", from.model, from.effort, from.maxTokens, from.transport);
    }

    /**
     * Uses a model with at most 16,000 tokens for each turn, and leaves the effort to the provider.
     *
     * @param model the name of the model at the provider
     * @return the adapter
     */
    public static OpenAI of(String model) {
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
                ADDRESS, Map.of("authorization", "Bearer " + HttpTransport.credential("OPENAI_API_KEY")));
    }

    /** Collects the settings of an OpenAI model. */
    public static final class Builder {
        private final String model;
        private Effort effort;
        private long maxTokens = 16_000;
        private Supplier<? extends ModelTransport> transport = OpenAI::connect;

        private Builder(String model) {
            this.model = model;
        }

        /**
         * Sets the effort of a reasoning model. Other models reject it.
         *
         * @param effort how much to think
         * @return this builder
         */
        public Builder effort(Effort effort) {
            this.effort = Objects.requireNonNull(effort, "effort");
            return this;
        }

        /**
         * Limits one turn, including its reasoning. The default is 16,000.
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
        public OpenAI build() {
            return new OpenAI(this);
        }
    }
}
