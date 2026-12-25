package com.materialize.workflows;

import java.time.Instant;
import java.util.Objects;
import java.util.Optional;

/**
 * What a decision wants to publish.
 *
 * {@snippet :
 * return Proposal.of("won").otherwise("lost").deadline(request.closesAt());
 * }
 *
 * <p>It is immutable. Each method returns another proposal.
 *
 * <p>A result can be null only if the decision publishes {@code Void} or {@code Object}. This one only
 * records that a row is done:
 *
 * {@snippet :
 * return Proposal.<Void>of(null).otherwise(null);
 * }
 *
 * <p>To publish a value that can be absent, use an {@link Inline} record as {@link Decision} shows.
 *
 * @param result the result if the rules pass and the reviewer accepts
 * @param otherwise the result if a rule refuses it. It is present exactly if the decision has rules, even
 *     if the result in it is null
 * @param deadline when to publish {@code otherwise} if the rules still wait
 * @param review who has to approve
 * @param <O> the result
 */
public record Proposal<O>(
        O result, Optional<Fallback<O>> otherwise, Optional<Instant> deadline, Optional<Review<O>> review) {
    /**
     * What to publish if a rule refuses the proposed result. An {@code Optional} cannot hold null, so this
     * tells a null result from none.
     *
     * @param result the other result
     * @param <O> the result
     */
    public record Fallback<O>(O result) {}

    /** Checks that no option is null. The result can be. */
    public Proposal {
        Objects.requireNonNull(otherwise, "otherwise");
        Objects.requireNonNull(deadline, "deadline");
        Objects.requireNonNull(review, "review");
    }

    /**
     * Proposes a result. That is all a decision without rules or a review needs.
     *
     * @param result the result, which can be null if the decision publishes {@code Void} or {@code Object}
     * @param <O> the result
     * @return the proposal
     */
    public static <O> Proposal<O> of(O result) {
        return new Proposal<>(result, Optional.empty(), Optional.empty(), Optional.empty());
    }

    /**
     * Sets what to publish if a rule refuses the result. A decision with rules needs this, and one without
     * cannot have it.
     *
     * @param result the other result. Null is a result too, and does not mean that there is none
     * @return the proposal
     */
    public Proposal<O> otherwise(O result) {
        return new Proposal<>(this.result, Optional.of(new Fallback<>(result)), deadline, review);
    }

    /**
     * Publishes the other result if the rules still wait at this time. Without a deadline a decision can
     * wait forever. Only a decision with rules can have one.
     *
     * @param time the deadline, rounded up to a whole millisecond
     * @return the proposal
     */
    public Proposal<O> deadline(Instant time) {
        return new Proposal<>(result, otherwise, Optional.of(time), review);
    }

    /**
     * Waits for somebody to approve. What the rules took stays taken meanwhile.
     *
     * @param review where the answer appears and what it means
     * @return the proposal
     */
    public Proposal<O> review(Review<O> review) {
        return new Proposal<>(result, otherwise, deadline, Optional.of(review));
    }
}
