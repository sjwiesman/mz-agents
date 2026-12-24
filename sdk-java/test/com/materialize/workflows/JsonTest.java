package com.materialize.workflows;

import static com.materialize.workflows.Tests.equal;
import static com.materialize.workflows.Tests.fails;

/** Which text a value has, and which text a value accepts. */
public final class JsonTest {
    public record Size(long units) {}

    public record Item(boolean fragile, @WireName("item_size") Size size, String id) {}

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
