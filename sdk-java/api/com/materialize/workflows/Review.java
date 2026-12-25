package com.materialize.workflows;

import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * Waits for a row that approves or rejects a {@link Proposal}.
 *
 * {@snippet :
 * Review.of(VOTES, "approved", Map.of("rejected", "no", "expired", "no answer"))
 *         .timeout(Duration.ofHours(1))
 * }
 *
 * <p>{@code mw.pending_decisions} lists what waits, with an {@code admission_id}. The view has that ID as
 * its key and a text column {@code outcome}. The first row whose outcome is a known label decides, for good.
 *
 * @param view where the answers appear. The decision lists it in reads
 * @param accept the outcome that publishes the proposed result and keeps what the rules took
 * @param release each other outcome with the result to publish. It gives back what the rules took
 * @param timeout how long to wait before publishing the result for {@code expired}
 * @param <O> the result of the decision
 */
public record Review<O>(View<?> view, String accept, Map<String, O> release, Optional<Duration> timeout) {
    private static final String EXPIRED = "expired";

    /** Checks the view, the labels and the timeout. */
    public Review {
        String where = "review in " + Objects.requireNonNull(view, "view");
        ValueType field = view.type().fields().get("outcome");
        if (field != ValueType.Scalar.TEXT && !(field instanceof ValueType.Text)) {
            throw new IllegalArgumentException(where + ": the view needs a text field outcome");
        }
        Checks.text(where, "an outcome", accept);
        release = Map.copyOf(release);
        for (String outcome : release.keySet()) {
            Checks.text(where, "an outcome", outcome);
        }
        if (release.containsKey(accept)) {
            throw new IllegalArgumentException(where + ": " + accept + " cannot both accept and release");
        }
        if (timeout.isPresent()) {
            Checks.milliseconds(where, "the timeout", timeout.get());
            if (!release.containsKey(EXPIRED)) {
                throw new IllegalArgumentException(where + ": a timeout needs a result for " + EXPIRED);
            }
        }
    }

    /**
     * Describes a review without a timeout.
     *
     * @param view where the answers appear
     * @param accept the outcome that accepts
     * @param release each other outcome with its result
     * @param <O> the result of the decision
     * @return the review
     * @throws IllegalArgumentException if the view has no text field {@code outcome} or an outcome is both
     *     accepted and released
     */
    public static <O> Review<O> of(View<?> view, String accept, Map<String, O> release) {
        return new Review<>(view, accept, release, Optional.empty());
    }

    /**
     * Gives up after a while.
     *
     * @param timeout whole milliseconds
     * @return the review
     * @throws IllegalArgumentException if there is no result for the outcome {@code expired}
     */
    public Review<O> timeout(Duration timeout) {
        return new Review<>(view, accept, release, Optional.of(timeout));
    }
}
