package com.materialize.workflows;

import java.nio.charset.StandardCharsets;
import java.time.DateTimeException;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.Comparator;
import java.util.Map;
import java.util.regex.Pattern;

/** Limits that every definition shares. They match the checks of the portable contract. */
final class Checks {
    static final long MAX_NUMBER = 1_000_000_000_000_000L;

    /** The order of UTF-8 bytes is the order of code points. That of {@code String} is not. */
    static final Comparator<String> CODE_POINTS =
            Comparator.comparing(text -> text.getBytes(StandardCharsets.UTF_8), Arrays::compareUnsigned);

    private static final Pattern NAME = Pattern.compile("[^@/:][^/:]*");

    private Checks() {}

    static String name(String kind, String name) {
        if (name == null || !NAME.matcher(name).matches() || !unicode(name)) {
            throw new IllegalArgumentException(
                    kind + " " + name + ": a name is not empty, has no / or : and does not start with @");
        }
        return name;
    }

    static String text(String where, String what, String value) {
        if (value == null || value.isEmpty() || !unicode(value)) {
            throw new IllegalArgumentException(where + ": " + what + " must be nonempty, valid Unicode text");
        }
        return value;
    }

    static long number(String where, String what, long value) {
        if (value < 0 || value > MAX_NUMBER) {
            throw new IllegalArgumentException(where + ": " + what + " must be from 0 to 10^15, not " + value);
        }
        return value;
    }

    /** Rejects a fraction of a millisecond, because rounding would change what the author wrote. */
    static long milliseconds(String where, String what, Duration duration) {
        if (duration == null
                || duration.compareTo(Duration.ofMillis(1)) < 0
                || duration.compareTo(Duration.ofMillis(MAX_NUMBER)) > 0
                || duration.getNano() % 1_000_000 != 0) {
            throw new IllegalArgumentException(
                    where + ": " + what + " must be whole milliseconds from 1 to 10^15, not " + duration);
        }
        return duration.toMillis();
    }

    /** Rounds up to a millisecond, so that nothing happens before the time that the author gave. */
    static long epochMilliseconds(String what, Instant time) {
        try {
            long rounded = time.plusNanos(999_999).toEpochMilli();
            if (rounded <= MAX_NUMBER) {
                return rounded;
            }
        } catch (DateTimeException | ArithmeticException overflow) {
            // It gets the same error as any other time that is out of range.
        }
        throw new IllegalArgumentException(what + " is out of range: " + time);
    }

    /** Adds a definition under its name, and returns whether it is new. */
    static <D extends Definition> boolean add(String where, Map<String, ? super D> known, D definition) {
        if (definition == null) {
            throw new IllegalArgumentException(where + ": a definition is null. Is a constant used before it is set?");
        }
        Object other = known.putIfAbsent(definition.name(), definition);
        if (other != null && other != definition) {
            throw new IllegalArgumentException(
                    where + ": " + other + " and " + definition + " are different definitions with one name");
        }
        return other == null;
    }

    static boolean unicode(String value) {
        return StandardCharsets.UTF_8.newEncoder().canEncode(value);
    }
}
