package com.materialize.workflows;

import java.math.BigDecimal;
import java.math.MathContext;
import java.math.RoundingMode;
import java.time.DateTimeException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.regex.Pattern;

/**
 * The text of numbers, decimals and timestamps in docs/contracts.md. Reading also accepts the spellings of
 * Materialize. A value that would change on the way is an error in both directions.
 *
 * <p>No message has the value in it, because that can be private.
 */
final class ValueCodec {
    /** The text of a decimal, except that zero has no sign. JSON Schema reads the pattern the same way. */
    static final Pattern DECIMAL = Pattern.compile("^-?(0|[1-9][0-9]*)(\\.[0-9]+)?$");

    /** Bounds the digits that a short number such as {@code 1e999999999} expands to. */
    private static final int MAX_SCALE = 1000;

    /** The contract has four digits for a year, and no year zero. */
    private static final Instant FIRST = Instant.parse("0001-01-01T00:00:00Z");

    private static final Instant END = Instant.parse("+10000-01-01T00:00:00Z");

    private ValueCodec() {}

    /**
     * Reads a JSON number. A double rarely equals its decimal text exactly, so the text has to be the
     * shortest one for the double, or the double rounded to as many digits as the text has.
     */
    static double readNumber(String json) {
        double value = Double.parseDouble(json);
        if (Double.isFinite(value)) {
            BigDecimal given = parse(json).stripTrailingZeros();
            var digits = new MathContext(given.precision(), RoundingMode.HALF_EVEN);
            if (given.compareTo(shortest(value)) == 0 || given.compareTo(new BigDecimal(value).round(digits)) == 0) {
                return value;
            }
        }
        throw new IllegalArgumentException("a double cannot hold the number");
    }

    static String writeNumber(double value) {
        if (!Double.isFinite(value)) {
            throw new IllegalArgumentException("a number is finite");
        }
        if (value == 0) {
            return Double.toString(value); // It keeps the sign.
        }
        String sign = value < 0 ? "-" : "";
        BigDecimal shortest = shortest(Math.abs(value));
        int exponent = shortest.precision() - shortest.scale() - 1;
        if (exponent >= -4 && exponent < 16) {
            String plain = shortest.toPlainString();
            return sign + plain + (plain.contains(".") ? "" : ".0");
        }
        String digits = shortest.unscaledValue().toString();
        String fraction = digits.length() == 1 ? "" : "." + digits.substring(1);
        String size = (Math.abs(exponent) < 10 ? "0" : "") + Math.abs(exponent);
        return sign + digits.charAt(0) + fraction + (exponent < 0 ? "e-" : "e+") + size;
    }

    /** The fewest digits that read back as the double, without trailing zeros. */
    private static BigDecimal shortest(double value) {
        BigDecimal shortest = new BigDecimal(Double.toString(value)).stripTrailingZeros();
        if (shortest.precision() == 2) {
            // Double.toString prefers two digits even if one is enough, as in 4.9E-324 for 5e-324.
            BigDecimal one = new BigDecimal(value).round(new MathContext(1, RoundingMode.HALF_EVEN));
            if (one.doubleValue() == value) {
                return one;
            }
        }
        return shortest;
    }

    /** Reads the text of a decimal. */
    static BigDecimal readDecimal(String text) {
        if (DECIMAL.matcher(text).matches()) {
            var value = new BigDecimal(text);
            if (value.signum() != 0 || !text.startsWith("-")) {
                return value;
            }
        }
        throw new IllegalArgumentException("a decimal is digits without an exponent, and zero has no sign");
    }

    /** Reads a JSON number as a decimal, because that is how Materialize writes one in a row. */
    static BigDecimal readDecimalNumber(String json) {
        BigDecimal value = parse(json);
        if (value.scale() > MAX_SCALE || value.scale() < -MAX_SCALE) {
            throw new IllegalArgumentException("a decimal number has an exponent of at most " + MAX_SCALE);
        }
        // The contract has no negative scale. Writing the zeros out changes no digit.
        return value.scale() < 0 ? value.setScale(0) : value;
    }

    /** Rejects a negative scale, because the value would read back with another one. */
    static String writeDecimal(BigDecimal value) {
        if (value.scale() < 0) {
            throw new IllegalArgumentException("a decimal has no negative scale. Use setScale(0) to write the zeros out");
        }
        return value.toPlainString();
    }

    /** Reads a time with any offset. Materialize puts a space before the time and writes UTC as +00. */
    static Instant readTimestamp(String text) {
        Instant time;
        try {
            time = OffsetDateTime.parse(text.replace(' ', 'T')).toInstant();
        } catch (DateTimeException _) {
            throw new IllegalArgumentException("a timestamp is an ISO 8601 date and time with an offset");
        }
        return portable(time);
    }

    static String writeTimestamp(Instant time) {
        String seconds = Instant.ofEpochSecond(portable(time).getEpochSecond()).toString();
        if (time.getNano() == 0) {
            return seconds;
        }
        String micros = String.valueOf(1_000_000 + time.getNano() / 1_000).substring(1);
        return seconds.substring(0, seconds.length() - 1) + "." + micros + "Z";
    }

    private static Instant portable(Instant time) {
        if (time.isBefore(FIRST) || !time.isBefore(END)) {
            throw new IllegalArgumentException("a timestamp is in the years 1 to 9999 in UTC");
        }
        if (time.getNano() % 1_000 != 0) {
            throw new IllegalArgumentException("a timestamp has whole microseconds. Truncate or round it first");
        }
        return time;
    }

    private static BigDecimal parse(String json) {
        try {
            return new BigDecimal(json);
        } catch (NumberFormatException _) {
            // The parser has checked the syntax, so only the exponent can be wrong.
            throw new IllegalArgumentException("the exponent of a number is out of range");
        }
    }
}
