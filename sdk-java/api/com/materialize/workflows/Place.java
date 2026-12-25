package com.materialize.workflows;

import java.time.Duration;
import java.util.Objects;
import java.util.Optional;

/**
 * Where a waiting request stands in line. Requests line up in the order they arrive.
 *
 * {@snippet :
 * Place.onArrival().defer(Duration.ofMinutes(5))          // lets urgent work go first
 * Place.onArrival().reserveAfter(Duration.ofSeconds(30))  // lets smaller requests pass for that long
 * }
 *
 * @param defer stands in line as if the request had arrived this much later
 * @param reserveAfter how long to wait before keeping the room it needs from later requests. If it is
 *     empty the request never does, so it could wait forever
 */
public record Place(Duration defer, Optional<Duration> reserveAfter) {
    private static final Place ON_ARRIVAL = new Place(Duration.ZERO, Optional.of(Duration.ZERO));

    /** Checks that both durations are whole milliseconds from 0 to 10^15. */
    public Place {
        check("defer", defer);
        Objects.requireNonNull(reserveAfter, "reserveAfter").ifPresent(after -> check("reserveAfter", after));
    }

    /**
     * The place that a request has by default. It is that of its arrival, and room is kept for it at once.
     *
     * @return the place
     */
    public static Place onArrival() {
        return ON_ARRIVAL;
    }

    /**
     * Lets requests that arrive up to this much later go first.
     *
     * @param defer whole milliseconds, or zero
     * @return a place with this delay
     */
    public Place defer(Duration defer) {
        return new Place(defer, reserveAfter);
    }

    /**
     * Lets later requests that fit pass for this long. After that the room it needs is kept for it.
     *
     * @param wait whole milliseconds, or zero to keep the room at once
     * @return a place with this wait
     */
    public Place reserveAfter(Duration wait) {
        return new Place(defer, Optional.of(wait));
    }

    /**
     * Always lets later requests that fit pass. A steady stream of them can keep the request waiting forever.
     *
     * @return a place that never keeps room
     */
    public Place neverReserve() {
        return new Place(defer, Optional.empty());
    }

    private static void check(String what, Duration duration) {
        if (duration == null
                || duration.isNegative()
                || duration.compareTo(Duration.ofMillis(Checks.MAX_NUMBER)) > 0
                || duration.getNano() % 1_000_000 != 0) {
            throw new IllegalArgumentException(
                    "place: " + what + " must be whole milliseconds from 0 to 10^15, not " + duration);
        }
    }
}
