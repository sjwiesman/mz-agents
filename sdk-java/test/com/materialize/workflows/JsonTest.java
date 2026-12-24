package com.materialize.workflows;

import static com.materialize.workflows.Tests.equal;
import static com.materialize.workflows.Tests.fails;

import com.fasterxml.jackson.core.JsonFactory;
import java.io.IOException;
import java.io.StringWriter;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;

/** Which text a value has, and which text a value accepts. */
public final class JsonTest {
    public record Size(long units) {}

    public record Item(boolean fragile, @WireName("item_size") Size size, String id) {}

    public record Reading(@WireName("unit_price") BigDecimal unitPrice, double weight, Double ratio, Instant at) {}

    public record Nothing() {}

    public record Picky(long units) {
        public Picky {
            if (units < 0) {
                throw new IllegalArgumentException("negative");
            }
        }
    }

    private JsonTest() {}

    static void register(Tests tests) {
        tests.test("a value has one canonical text", JsonTest::canonical);
        tests.test("a row can have any spelling and more columns", JsonTest::rows);
        tests.test("a value of another type is rejected", JsonTest::mismatches);
        tests.test("scalars have the text of the shared fixtures", JsonTest::fixtures);
        tests.test("a number has the fewest digits", JsonTest::numbers);
        tests.test("a decimal keeps its scale", JsonTest::decimals);
        tests.test("a timestamp has whole microseconds in UTC", JsonTest::timestamps);
        tests.test("a record has numbers, decimals and timestamps", JsonTest::readings);
        tests.test("a model hears which scalar is wrong", JsonTest::problems);
    }

    /** Reading is lenient, so an invalid text either fails or gets another spelling. */
    private static void fixtures() throws IOException {
        var types = Map.of(
                "boolean", boolean.class,
                "integer", long.class,
                "number", double.class,
                "decimal", BigDecimal.class,
                "timestamp", Instant.class,
                "text", String.class);
        var compact = new StringWriter();
        var factory = new JsonFactory();
        // The tests run in sdk-java.
        try (var in = factory.createParser(Files.readString(Path.of("../tests/contracts/values.json")));
                var out = factory.createGenerator(compact)) {
            in.nextToken();
            out.copyCurrentStructure(in);
        }
        var cases = Json.members(compact.toString());
        types.forEach((name, type) -> {
            var fixture = Json.members(cases.get(name));
            for (String quoted : Json.items(fixture.get("valid"))) {
                String text = Json.text(quoted);
                equal(text, respell(text, type));
            }
            for (String quoted : Json.items(fixture.get("invalid"))) {
                String text = Json.text(quoted);
                String written;
                try {
                    written = respell(text, type);
                } catch (IllegalArgumentException rejected) {
                    continue;
                }
                if (written.equals(text)) {
                    throw new AssertionError(name + " accepts " + text);
                }
            }
        });
    }

    private static String respell(String text, Class<?> type) {
        return Json.write(Json.read(text, type), type);
    }

    private static void numbers() {
        var texts = Map.ofEntries(
                Map.entry(0.0, "0.0"),
                Map.entry(-0.0, "-0.0"),
                Map.entry(100.0, "100.0"),
                Map.entry(-12.5, "-12.5"),
                Map.entry(0.1 + 0.2, "0.30000000000000004"),
                Map.entry(0.0001, "0.0001"),
                Map.entry(0.00001234, "1.234e-05"),
                Map.entry(9999999999999998.0, "9999999999999998.0"),
                Map.entry(1e16, "1e+16"),
                Map.entry(1e23, "1e+23"),
                Map.entry(-1.5e-300, "-1.5e-300"),
                Map.entry(Double.MIN_VALUE, "5e-324"),
                Map.entry(2 * Double.MIN_VALUE, "1e-323"),
                Map.entry(Double.MIN_NORMAL, "2.2250738585072014e-308"),
                Map.entry(Double.MAX_VALUE, "1.7976931348623157e+308"));
        texts.forEach((value, text) -> {
            equal(text, Json.write(value, double.class));
            equal(value, Json.read(text, Double.class));
        });

        // Materialize writes 1.0 as 1. More digits are fine if they are those of the double.
        equal(1.0, Json.read("1", double.class));
        equal(0.1, Json.read("0.100", double.class));
        equal(0.1, Json.read("0.10000000000000001", double.class));
        equal(0.1, Json.read("0.1000000000000000055511151231257827021181583404541015625", double.class));
        equal(9007199254740992.0, Json.read("9007199254740992", double.class));

        var type = IllegalArgumentException.class;
        for (String lossy : new String[] {
            "9007199254740993", "0.1000000000000000001", "1e999", "-1e999", "1e-400", "1e-99999999999"
        }) {
            fails(type, "", () -> Json.read(lossy, double.class));
        }
        for (double value : new double[] {Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY}) {
            fails(type, "finite", () -> Json.write(value, double.class));
        }
    }

    private static void decimals() {
        for (String text : new String[] {"0", "0.00", "1.0", "1.00", "-0.05", "0.0000000001", "1" + "0".repeat(50)}) {
            var value = new BigDecimal(text);
            equal("\"" + text + "\"", Json.write(value, BigDecimal.class));
            equal(value, Json.read("\"" + text + "\"", BigDecimal.class));
            equal(value, Json.read(text, BigDecimal.class)); // Materialize writes a number.
        }
        equal(new BigDecimal("1200"), Json.read("1.2e3", BigDecimal.class));
        equal(new BigDecimal("0.0012"), Json.read("1.2e-3", BigDecimal.class));

        var type = IllegalArgumentException.class;
        fails(type, "negative scale", () -> Json.write(new BigDecimal("1E+3"), BigDecimal.class));
        for (String huge : new String[] {"1e999999999", "1e-999999999", "1e99999999999"}) {
            fails(type, "exponent", () -> Json.read(huge, BigDecimal.class));
        }
    }

    private static void timestamps() {
        var texts = Map.of(
                "2026-12-24T09:30:00Z", "2026-12-24T09:30:00Z",
                "2026-12-24 10:30:00+01", "2026-12-24T09:30:00Z",
                "2026-12-24 09:30:00.5+00", "2026-12-24T09:30:00.500000Z",
                "2026-12-24T04:00:00.0000010-05:30", "2026-12-24T09:30:00.000001Z",
                "1969-12-31T23:59:59.999999Z", "1969-12-31T23:59:59.999999Z",
                "0001-01-01T00:00:00Z", "0001-01-01T00:00:00Z",
                "9999-12-31T23:59:59.999999Z", "9999-12-31T23:59:59.999999Z");
        texts.forEach((given, text) -> equal("\"" + text + "\"", respell("\"" + given + "\"", Instant.class)));

        var type = IllegalArgumentException.class;
        for (String wrong : new String[] {"2026-12-24 09:30:00", "2026-02-30T09:30:00Z", "2026-12-24T24:00:00Z", ""}) {
            fails(type, "with an offset", () -> Json.read("\"" + wrong + "\"", Instant.class));
        }
        fails(type, "microseconds", () -> Json.read("\"2026-12-24T09:30:00.0000001Z\"", Instant.class));
        fails(type, "years", () -> Json.read("\"0001-01-01T00:00:00+01:00\"", Instant.class));
        fails(type, "microseconds", () -> Json.write(Instant.EPOCH.plusNanos(1), Instant.class));
        fails(type, "years", () -> Json.write(Instant.MIN, Instant.class));
        fails(type, "years", () -> Json.write(Instant.MAX, Instant.class));
    }

    private static void readings() {
        var reading = new Reading(new BigDecimal("1.50"), 2, 0.5, Instant.EPOCH);
        String text = "{\"at\":\"1970-01-01T00:00:00Z\",\"ratio\":0.5,\"unit_price\":\"1.50\",\"weight\":2.0}";
        equal(text, Json.write(reading, Reading.class));
        equal(reading, Json.read(text, Reading.class));
        String row = "{\"at\": \"1970-01-01 00:00:00+00\", \"ratio\": 0.5, \"unit_price\": 1.50, \"weight\": 2}";
        equal(reading, Json.read(row, Reading.class));

        var type = IllegalArgumentException.class;
        fails(type, "at /unit_price", () -> Json.read("{\"unit_price\":\"1e3\"}", Reading.class));
        fails(type, "at /unit_price", () -> Json.read("{\"unit_price\":true}", Reading.class));
        fails(type, "at /weight", () -> Json.read("{\"weight\":1e999}", Reading.class));
        fails(type, "at /weight", () -> Json.read("{\"weight\":\"2.0\"}", Reading.class));
        fails(type, "at /at", () -> Json.read("{\"at\":\"soon\"}", Reading.class));
        fails(type, "at /at", () -> Json.read("{\"at\":0}", Reading.class));
    }

    private static void problems() {
        var type = ValueType.of("reading", Reading.class);
        String good = "{\"at\":\"1970-01-01T00:00:00Z\",\"ratio\":1,\"unit_price\":\"1.50\",\"weight\":2.5}";
        equal(List.of(), Json.problems(good, type));
        String bad = "{\"at\":\"soon\",\"ratio\":\"1\",\"unit_price\":1.5,\"weight\":9007199254740993}";
        var problems = Json.problems(bad, type);
        equal(4, problems.size());
        for (String field : new String[] {"at", "ratio", "unit_price", "weight"}) {
            equal(true, problems.stream().anyMatch(problem -> problem.startsWith(field + ": expected ")));
        }

        equal("{\"type\":\"number\"}", Json.schema(ValueType.Scalar.NUMBER));
        equal("{\"format\":\"date-time\",\"type\":\"string\"}", Json.schema(ValueType.Scalar.TIMESTAMP));
        equal(
                "{\"pattern\":\"^-?(0|[1-9][0-9]*)(\\\\.[0-9]+)?$\",\"type\":\"string\"}",
                Json.schema(ValueType.Scalar.DECIMAL));
    }

    private static void canonical() {
        var item = new Item(true, new Size(-3), "A");
        String text = "{\"fragile\":true,\"id\":\"A\",\"item_size\":{\"units\":-3}}";
        equal(text, Json.write(item, Item.class));
        equal(item, Json.read(text, Item.class));
        equal("[" + text + "]", Json.writeArguments(item, Item.class));
        equal("{}", Json.write(new Nothing(), Nothing.class));
        equal(new Nothing(), Json.read("{}", Nothing.class));
        equal("\"\\\"\\\\\\b\\f\\n\\r\\t\\u001f/\u007f\u00e9\ud83d\ude9a\"",
                Json.write("\"\\\b\f\n\r\t\u001f/\u007f\u00e9\ud83d\ude9a", String.class));
        equal("-9223372036854775808", Json.write(Long.MIN_VALUE, long.class));
    }

    private static void rows() {
        equal(new Size(4), Json.read("{ \"zone\": [{\"units\": 5}], \"units\" : 4 }", Size.class));
        equal("\u00e9", Json.read("\"\\u00e9\"", String.class));
        equal("West", Json.readArguments("[ \"West\" ]", String.class));
    }

    private static void mismatches() {
        var type = IllegalArgumentException.class;
        fails(type, "at /units", () -> Json.read("{\"units\":\"4\"}", Size.class));
        fails(type, "needs the field units", () -> Json.read("{}", Size.class));
        fails(type, "at /units", () -> Json.read("{\"units\":null}", Size.class));
        fails(type, "rejects its fields", () -> Json.read("{\"units\":-1}", Picky.class));
        for (String wrong : new String[] {"", "4.0", "true", "9223372036854775808", "4 5", "[4]"}) {
            fails(type, "", () -> Json.read(wrong, long.class));
        }
        fails(type, "", () -> Json.read("{\"units\":1,\"units\":2}", Size.class));
        fails(type, "", () -> Json.readArguments("[1,2]", long.class));
        fails(type, "valid Unicode", () -> Json.write("\ud800", String.class));
        fails(type, "null is not", () -> Json.write(null, Long.class));
    }
}
