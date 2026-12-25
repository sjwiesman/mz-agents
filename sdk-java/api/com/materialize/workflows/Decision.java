package com.materialize.workflows;

/**
 * Decides each row of a view once. The result never changes, even if the row does or goes away. To decide
 * again, use a new key. Use a {@link Workflow} if later changes should revise the result.
 *
 * {@snippet :
 * static final Decision<Request, String> CLAIM =
 *         Decision.builder("claim", REQUESTS, String.class).limitedBy(SEATS).build();
 * }
 *
 * <p>The code is bound in each application with {@link Application.Builder#bind(Decision)}. It can only
 * read, and returns a {@link Proposal}. The result and everything that its rules take become final together.
 *
 * <p>A decision without a result publishes {@code Void}. For a result that can be absent, use an
 * {@link Inline} record:
 *
 * {@snippet :
 * @Inline
 * public record Seat(Optional<String> number) {}
 *
 * static final Decision<Request, Seat> ASSIGN = Decision.builder("assign", REQUESTS, Seat.class).build();
 * }
 *
 * <p>It publishes the text or null. Reading it returns empty while the row is not decided, and then a
 * {@code Seat}, which has no number if the result is null. Reading a {@code Void} result always returns
 * empty.
 *
 * @param <I> the row to decide
 * @param <O> the result
 */
public final class Decision<I, O> implements Definition {
    private final String name;
    private final View<I> over;
    private final Class<O> output;
    private final ValueType outputType;
    private final Grants grants;
    private final RuleSet rules;
    private final Page page;

    private Decision(Builder<I, O> from) {
        name = from.name;
        over = from.over;
        if (over == null) {
            throw new IllegalArgumentException(this + ": a view is required. Is a constant used before it is set?");
        }
        output = from.output;
        outputType = ValueType.of(this + ": output", output);
        grants = from.grants.build();
        rules = from.rules.build();
        page = from.page;
    }

    /**
     * Starts a definition.
     *
     * @param name the portable name, which no workflow or compute of the application shares
     * @param over the view whose rows start it. To read other rows of it, list it in reads too
     * @param output a public record, a scalar or {@code Void}
     * @param <I> the row to decide
     * @param <O> the result
     * @return a builder
     */
    public static <I, O> Builder<I, O> builder(String name, View<I> over, Class<O> output) {
        return new Builder<>(name, over, output);
    }

    @Override
    public String name() {
        return name;
    }

    View<I> over() {
        return over;
    }

    Class<O> output() {
        return output;
    }

    ValueType outputType() {
        return outputType;
    }

    Grants grants() {
        return grants;
    }

    RuleSet rules() {
        return rules;
    }

    /** The list that it settles together, or null for a single result. */
    Page page() {
        return page;
    }

    @Override
    public String toString() {
        return "decision " + name;
    }

    /**
     * Collects the options of a decision.
     *
     * @param <I> the row to decide
     * @param <O> the result
     */
    public static final class Builder<I, O> {
        private final String name;
        private final View<I> over;
        private final Class<O> output;
        private final Grants.Builder grants;
        private final RuleSet.Builder rules;
        private Page page;

        private Builder(String name, View<I> over, Class<O> output) {
            this.name = Checks.name("decision", name);
            this.over = over;
            this.output = output;
            this.grants = new Grants.Builder("decision " + name);
            this.rules = new RuleSet.Builder("decision " + name);
        }

        /**
         * Grants reads of these views.
         *
         * @param views what the handler passes to {@link ReadContext#read(View, String)}, and the view of a
         *     {@link Review}
         * @return this builder
         */
        public Builder<I, O> reads(View<?>... views) {
            grants.reads(views);
            return this;
        }

        /**
         * Grants reads of the results of these other decisions. It cannot read the result of a workflow,
         * because that can still change.
         *
         * @param decisions what the handler passes to {@link ReadContext#read(Decision, String)}
         * @return this builder
         */
        public Builder<I, O> reads(Decision<?, ?>... decisions) {
            grants.reads(decisions);
            return this;
        }

        /**
         * Declares that the result has rules. Each application then binds
         * {@link Application.DecisionBinding#rules}, which can name only what is listed here, and each
         * proposal says what to publish {@linkplain Proposal#otherwise(Object) otherwise}. List nothing for
         * rules that only test constants. Calling this again adds to the list.
         *
         * @param sources each {@link Pool}, {@link Counter} and {@link View} that the rules read or change.
         *     A view here is only for rules, so list it in reads too if the handler reads it
         * @return this builder
         * @throws IllegalArgumentException if a source is null or shares its name with a different one
         */
        public Builder<I, O> limitedBy(RuleSource... sources) {
            rules.limitedBy(sources);
            return this;
        }

        /**
         * Says where the decision stands in line while its rules make it wait. It needs
         * {@link #limitedBy limitedBy}. The default is {@link Place#onArrival}.
         *
         * @param place the place in line
         * @return this builder
         */
        public Builder<I, O> place(Place place) {
            rules.place(place);
            return this;
        }

        /**
         * Waits in line if a pool is short. It needs {@link #limitedBy limitedBy}. By default the other result is published at once. Give the
         * proposal a {@linkplain Proposal#deadline(java.time.Instant) deadline} to limit the wait.
         *
         * @return this builder
         */
        public Builder<I, O> waitForRoom() {
            rules.waitForRoom();
            return this;
        }

        /**
         * Settles a list of records together. The output is then an array with one value for each record. Such
         * a decision has no rules.
         *
         * @param page which list of the row to settle
         * @return this builder
         * @throws IllegalArgumentException if the page is null
         */
        public Builder<I, O> page(Page page) {
            if (page == null) {
                throw new IllegalArgumentException("decision " + name + ": a page is required");
            }
            this.page = page;
            return this;
        }

        /**
         * Checks the options.
         *
         * @return the definition, which later changes to this builder do not affect
         * @throws IllegalArgumentException if a type has no portable form, or it waits or has a place in line
         *     without limitedBy
         */
        public Decision<I, O> build() {
            return new Decision<>(this);
        }
    }
}
