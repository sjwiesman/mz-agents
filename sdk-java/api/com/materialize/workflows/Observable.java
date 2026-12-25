package com.materialize.workflows;

import java.time.Duration;

/**
 * A question to an outside service that changes nothing there. Use an {@link Action} for a call that does.
 *
 * {@snippet :
 * static final Observable<String, Long> EXCHANGE_RATE =
 *         Observable.builder("exchange_rate", String.class, Long.class)
 *                 .ttl(Duration.ofMinutes(1))
 *                 .build();
 * }
 *
 * <p>Each workflow row keeps its own answer to the same input. To share one answer, let a workflow over
 * the shared keys ask, and read its result.
 *
 * <p>The code that asks the service is bound in each application with
 * {@link Application.Builder#bind(Observable)}.
 *
 * @param <I> the input
 * @param <R> the answer
 */
public final class Observable<I, R> implements Definition {
    private final String name;
    private final Class<I> input;
    private final Class<R> output;
    private final ValueType inputType;
    private final ValueType outputType;
    private final String version;
    private final long timeoutMillis;
    private final long ttlMillis;
    private final RuleSet rules;

    private Observable(Builder<I, R> from) {
        name = from.name;
        input = from.input;
        output = from.output;
        inputType = ValueType.of(this + ": input", input);
        outputType = ValueType.of(this + ": output", output);
        version = from.version;
        timeoutMillis = from.timeoutMillis;
        ttlMillis = from.ttlMillis;
        rules = from.rules.build();
    }

    /**
     * Starts a definition.
     *
     * @param name the portable name, which no other observable or model of the application shares
     * @param input a public record or a scalar
     * @param output a public record or a scalar
     * @param <I> the input
     * @param <R> the answer
     * @return a builder
     */
    public static <I, R> Builder<I, R> builder(String name, Class<I> input, Class<R> output) {
        return new Builder<>(name, input, output);
    }

    @Override
    public String name() {
        return name;
    }

    Class<I> input() {
        return input;
    }

    Class<R> output() {
        return output;
    }

    ValueType inputType() {
        return inputType;
    }

    ValueType outputType() {
        return outputType;
    }

    String version() {
        return version;
    }

    long timeoutMillis() {
        return timeoutMillis;
    }

    /** How long an answer counts, or zero if it stays. */
    long ttlMillis() {
        return ttlMillis;
    }

    RuleSet rules() {
        return rules;
    }

    @Override
    public String toString() {
        return "observable " + name;
    }

    /**
     * Collects the options of an observable.
     *
     * @param <I> the input
     * @param <R> the answer
     */
    public static final class Builder<I, R> {
        private final String name;
        private final Class<I> input;
        private final Class<R> output;
        private final RuleSet.Builder rules;
        private String version = "1";
        private long timeoutMillis = 10_000;
        private long ttlMillis;

        private Builder(String name, Class<I> input, Class<R> output) {
            this.name = Checks.name("observable", name);
            this.input = input;
            this.output = output;
            this.rules = new RuleSet.Builder(where());
        }

        /**
         * Names everything outside the input that changes answers. It is part of every question, so a new
         * version asks them all again. The default is {@code "1"}.
         *
         * @param version nonempty text
         * @return this builder
         */
        public Builder<I, R> version(String version) {
            this.version = Checks.text(where(), "the version", version);
            return this;
        }

        /**
         * Asks again after this long. By default an answer stays. A decision cannot depend on an answer that
         * expires, and neither can a workflow that uses an
         * {@linkplain Action#allocation(String, Class) allocation}.
         *
         * @param ttl whole milliseconds
         * @return this builder
         */
        public Builder<I, R> ttl(Duration ttl) {
            ttlMillis = Checks.milliseconds(where(), "the time to live", ttl);
            return this;
        }

        /**
         * Limits one call to the service. The default is ten seconds.
         *
         * @param timeout whole milliseconds
         * @return this builder
         */
        public Builder<I, R> timeout(Duration timeout) {
            timeoutMillis = Checks.milliseconds(where(), "the timeout", timeout);
            return this;
        }

        /**
         * Declares that calls have rules. Each application then binds a policy, which can name only what is
         * listed here. A call waits until its rules pass, so use {@link Rule#waitFor} and not
         * {@link Rule#require}. List nothing for rules that only test constants. Calling this again adds to
         * the list.
         *
         * @param sources each {@link Pool}, {@link Counter} and {@link View} that the rules read or change
         * @return this builder
         * @throws IllegalArgumentException if a source is null or shares its name with a different one
         */
        public Builder<I, R> limitedBy(RuleSource... sources) {
            rules.limitedBy(sources);
            return this;
        }

        /**
         * Says where a call stands in line while its rules make it wait. It needs
         * {@link #limitedBy limitedBy}. The default is {@link Place#onArrival}.
         *
         * @param place the place in line
         * @return this builder
         */
        public Builder<I, R> place(Place place) {
            rules.place(place);
            return this;
        }

        /**
         * Checks the options.
         *
         * @return the definition, which later changes to this builder do not affect
         * @throws IllegalArgumentException if a type has no portable form or it has a place in line without
         *     limitedBy
         */
        public Observable<I, R> build() {
            return new Observable<>(this);
        }

        private String where() {
            return "observable " + name;
        }
    }
}
