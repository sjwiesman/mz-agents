package com.materialize.workflows;

import java.time.Duration;

/**
 * A language model that an {@link Agent} asks.
 *
 * {@snippet :
 * static final Model MODEL = Model.of("model", "provider-model-1/temperature-0");
 * static final Model LIMITED = Model.builder("limited", "provider-model-1/max-4096")
 *         .maxTokens(4_096)
 *         .limitedBy(TOKENS)
 *         .build();
 * }
 *
 * <p>The code that calls the provider is bound in each application with
 * {@link Application.Builder#bind(Model)}. A reply is kept, so an equal request asks only once.
 */
public final class Model implements Definition {
    private final String name;
    private final String version;
    private final long timeoutMillis;
    private final long maxTokens;
    private final RuleSet rules;

    private Model(Builder from) {
        name = from.name;
        version = from.version;
        timeoutMillis = from.timeoutMillis;
        maxTokens = from.maxTokens;
        rules = from.rules.build();
    }

    /**
     * Defines a model with a timeout of two minutes and no rules.
     *
     * @param name the portable name
     * @param version names every setting that changes answers. A new version asks every question again
     * @return the definition
     */
    public static Model of(String name, String version) {
        return builder(name, version).build();
    }

    /**
     * Defines a model without rules.
     *
     * @param name the portable name
     * @param version names every setting that changes answers. A new version asks every question again
     * @param timeout limits one call, in whole milliseconds
     * @return the definition
     */
    public static Model of(String name, String version, Duration timeout) {
        return builder(name, version).timeout(timeout).build();
    }

    /**
     * Starts a definition.
     *
     * @param name the portable name, which no observable of the application shares
     * @param version names every setting that changes answers. A new version asks every question again
     * @return a builder
     */
    public static Builder builder(String name, String version) {
        return new Builder(name, version);
    }

    /**
     * Copies the adapter settings that determine the identity and cost of a turn. The definition
     * retains no client or code. Bind the adapter with {@link Application.ModelBinding#adapter}.
     *
     * @param name the portable name
     * @param adapter the configured model provider
     * @return a builder
     */
    public static Builder builder(String name, ModelAdapter adapter) {
        return builder(name, adapter.version()).maxTokens(adapter.maxTokens());
    }

    @Override
    public String name() {
        return name;
    }

    String version() {
        return version;
    }

    long timeoutMillis() {
        return timeoutMillis;
    }

    /** The most tokens that one reply can have, or zero if the definition does not say. */
    long maxTokens() {
        return maxTokens;
    }

    RuleSet rules() {
        return rules;
    }

    @Override
    public String toString() {
        return "model " + name;
    }

    /** Collects the options of a model. */
    public static final class Builder {
        private final String name;
        private final String version;
        private final RuleSet.Builder rules;
        private long timeoutMillis = Duration.ofMinutes(2).toMillis();
        private long maxTokens;

        private Builder(String name, String version) {
            this.name = Checks.name("model", name);
            this.version = Checks.text(where(), "the version", version);
            this.rules = new RuleSet.Builder(where());
        }

        /**
         * Limits one call to the provider. The default is two minutes.
         *
         * @param timeout whole milliseconds
         * @return this builder
         */
        public Builder timeout(Duration timeout) {
            timeoutMillis = Checks.milliseconds(where(), "the timeout", timeout);
            return this;
        }

        /**
         * Says how many tokens one reply can have, so that rules can estimate what a turn uses at most. This
         * does not limit the provider. Its client has to send the same number, and the version has to name
         * it if it changes answers. The default is zero, which leaves the reply out of the estimate.
         *
         * @param tokens zero or more
         * @return this builder
         */
        public Builder maxTokens(long tokens) {
            maxTokens = Checks.number(where(), "the token limit", tokens);
            return this;
        }

        /**
         * Declares that turns have rules. Each application then binds a policy, which can name only what is
         * listed here. A turn waits until its rules pass, so use {@link Rule#waitFor} and not
         * {@link Rule#require}. List nothing for rules that only test constants. Calling this again adds to
         * the list.
         *
         * @param sources each {@link Pool}, {@link Counter} and {@link View} that the rules read or change
         * @return this builder
         * @throws IllegalArgumentException if a source is null or shares its name with a different one
         */
        public Builder limitedBy(RuleSource... sources) {
            rules.limitedBy(sources);
            return this;
        }

        /**
         * Says where a turn stands in line while its rules make it wait. It needs
         * {@link #limitedBy limitedBy}. The default is {@link Place#onArrival}.
         *
         * @param place the place in line
         * @return this builder
         */
        public Builder place(Place place) {
            rules.place(place);
            return this;
        }

        /**
         * Checks the options.
         *
         * @return the definition, which later changes to this builder do not affect
         * @throws IllegalArgumentException if it has a place in line without limitedBy
         */
        public Model build() {
            return new Model(this);
        }

        private String where() {
            return "model " + name;
        }
    }
}
