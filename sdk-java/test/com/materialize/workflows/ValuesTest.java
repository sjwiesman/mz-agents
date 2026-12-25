package com.materialize.workflows;

import static com.materialize.workflows.Tests.equal;
import static com.materialize.workflows.Tests.fails;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** The JSON and the schema of composed types. */
public final class ValuesTest {
    public enum Status {
        @WireValue("paid")
        PAID,
        OPEN {
            @Override
            public String toString() {
                return "a constant with a body";
            }
        }
    }

    public enum Twice {
        @WireValue("B")
        A,
        B
    }

    public record Line(String sku, int units) {}

    public record Order(
            List<Line> lines,
            Map<String, List<Optional<Long>>> counts,
            Optional<Line> gift,
            Status status,
            Object extra,
            Void nothing) {}

    public record Limits(
            @Length(min = 1, max = 3) String code,
            @Length(max = 2) List<@Length(max = 1) String> tags,
            @Range(min = 1) long low,
            @Range(min = -5, max = 5) int near,
            @OneOf({"b", "a"}) String letter,
            @OneOf(integers = {10, 9}) int size,
            @Length(min = 1) Map<@Length(max = 2) String, Boolean> flags) {}

    public sealed interface Payment {}

    public record Card(@OneOf("card") String kind, String number) implements Payment {}

    public record Voucher(@OneOf("voucher") String kind, String number) implements Payment {}

    public sealed interface Transfer extends Payment {}

    public record Wire(String iban) implements Transfer {}

    public record WireWithNote(String iban, @Range(max = 9) long note) implements Transfer {}

    public record Bill(Payment payment, Optional<Payment> fallback) {}

    public sealed interface Same {}

    public record Left(long value) implements Same {}

    public record Right(double value) implements Same {}

    public record Tree(String name, List<Tree> children) {}

    public record Chain(long value, Optional<Chain> next) {}

    public record Loop(String id, Loop next) {}

    public record Ping(Pong pong) {}

    public record Pong(Ping ping) {}

    public sealed interface Expression {}

    public record Num(long value) implements Expression {}

    public record Add(Expression left, Expression right) implements Expression {}

    public record BadLength(@Length(max = 1) long value) {}

    public record BadRange(@Range(min = 1) String value) {}

    public record BadLiteral(@OneOf(integers = 1) String value) {}

    public record NoInteger(@Range(min = 3_000_000_000L) int value) {}

    public record BadKeys(Map<Long, String> value) {}

    public record Nested(Optional<Optional<String>> value) {}

    public record Wild(List<? extends Line> value) {}

    public record Arrays2(long[][] grid, @Length(max = 1) String @Length(max = 2) [] names) {}

    private static final Class<IllegalArgumentException> INVALID = IllegalArgumentException.class;

    private ValuesTest() {}

    static void run() {
        composed();
        arrays();
        anything();
        limits();
        unions();
        recursion();
        schemas();
        models();
        keys();
        rejected();
    }

    private static <T> void same(String json, T value, Class<T> type) {
        equal(json, Json.write(value, type));
        equal(value, Json.read(json, type));
    }

    private static void composed() {
        var counts = new HashMap<String, List<Optional<Long>>>();
        counts.put("\ud83d\ude9a", List.of());
        counts.put("\uff5e", List.of(Optional.of(1L), Optional.empty()));
        var order = new Order(
                List.of(new Line("A", 2)), counts, Optional.empty(), Status.PAID, Map.of("a", List.of(1L, 1.0)), null);
        // The keys sort by code point.
        same(
                "{\"counts\":{\"\uff5e\":[1,null],\"\ud83d\ude9a\":[]},\"extra\":{\"a\":[1,1.0]},\"gift\":null,"
                        + "\"lines\":[{\"sku\":\"A\",\"units\":2}],\"nothing\":null,\"status\":\"paid\"}",
                order,
                Order.class);
        var gift = new Order(List.of(), Map.of(), Optional.of(new Line("B", 1)), Status.OPEN, null, null);
        same(
                "{\"counts\":{},\"extra\":null,\"gift\":{\"sku\":\"B\",\"units\":1},"
                        + "\"lines\":[],\"nothing\":null,\"status\":\"OPEN\"}",
                gift,
                Order.class);

        fails(INVALID, "at /counts/x/0", () -> Json.read("{\"counts\":{\"x\":[\"1\"]}}", Order.class));
        fails(INVALID, "at /status", () -> Json.read("{\"status\":\"PAID\"}", Order.class));
        fails(INVALID, "needs the field", () -> Json.read("{}", Order.class));
        fails(INVALID, "null is not", () -> Json.write(new Order(null, null, null, null, null, null), Order.class));
        fails(UnsupportedOperationException.class, "",
                () -> Json.read("{\"children\":[],\"name\":\"a\"}", Tree.class).children().add(null));
    }

    private static void arrays() {
        equal("[\"a\",\"b\"]", Json.write(new String[] {"a", "b"}, String[].class));
        equal(List.of("a", "b"), Arrays.asList(Json.read(" [\"a\", \"b\"]", String[].class)));
        equal("[1,2]", Json.write(new int[] {1, 2}, int[].class));
        equal(true, Arrays.equals(new int[] {1, 2}, Json.read("[1,2]", int[].class)));
        equal(true, Arrays.equals(new Line[] {new Line("A", 1)},
                Json.read("[{\"sku\":\"A\",\"units\":1}]", Line[].class)));
        String grid = "{\"grid\":[[1],[]],\"names\":[\"a\"]}";
        equal(grid, Json.write(Json.read(grid, Arrays2.class), Arrays2.class));
        fails(INVALID, "at /names", () -> Json.read("{\"names\":[\"a\",\"b\",\"c\"]}", Arrays2.class));
        fails(INVALID, "at /names/0", () -> Json.read("{\"names\":[\"ab\"]}", Arrays2.class));
    }

    private static void anything() {
        String json = "{\"a\":[1,1.5,true,null,\"x\"],\"b\":{}}";
        equal(json, Json.write(Json.read(json, Object.class), Object.class));
        // Other types are written like fields of that type.
        equal(
                "[{\"sku\":\"A\",\"units\":1},\"OPEN\",3,null]",
                Json.write(Arrays.asList(new Line("A", 1), Status.OPEN, 3, Optional.empty()), Object.class));
        fails(INVALID, "keys of a map", () -> Json.write(Map.of(1, 2), Object.class));
        fails(INVALID, "has no portable form", () -> Json.write(new Object(), Object.class));
        fails(INVALID, "has no portable form", () -> Json.write(Thread.currentThread(), Object.class));
        var endless = new ArrayList<Object>();
        endless.add(endless);
        fails(INVALID, "at most 100 levels", () -> Json.write(endless, Object.class));

        equal("null", Json.write(null, Void.class));
        equal(true, Json.read("null", Void.class) == null);
        fails(INVALID, "", () -> Json.read("0", Void.class));
    }

    private static final String LIMITS = "{\"code\":%s,\"flags\":%s,\"letter\":%s,\"low\":%s,\"near\":%s,"
            + "\"size\":%s,\"tags\":%s}";

    private static final List<String> GOOD =
            List.of("\"\ud83d\ude9aab\"", "{\"x\":true}", "\"a\"", "1", "-5", "9", "[\"t\"]");

    private static void limits() {
        // The length of text counts code points.
        var good = new Limits("\ud83d\ude9aab", List.of("t"), 1, -5, "a", 9, Map.of("x", true));
        same(LIMITS.formatted(GOOD.toArray()), good, Limits.class);

        var type = ValueType.of("limits", Limits.class);
        equal(List.of(), Json.problems(LIMITS.formatted(GOOD.toArray()), type));
        for (var bad : List.of(
                List.of("\"\"", "{}", "\"c\"", "0", "6", "8", "[\"a\",\"b\",\"c\"]"),
                List.of("\"abcd\"", "{\"long\":true}", "\"\"", "-1", "-6", "11", "[\"ab\"]"))) {
            for (int i = 0; i < bad.size(); i++) {
                var values = new ArrayList<>(GOOD);
                values.set(i, bad.get(i));
                String json = LIMITS.formatted(values.toArray());
                fails(INVALID, "expected ", () -> Json.read(json, Limits.class));
                equal(1, Json.problems(json, type).size());
            }
        }
        fails(INVALID, "at /size", () -> Json.read("{\"size\":8}", Limits.class));
        var wrong = new Limits("abcd", List.of(), 1, 0, "a", 9, Map.of("x", true));
        fails(INVALID, "text of 1 to 3 characters", () -> Json.write(wrong, Limits.class));
        fails(INVALID, "expected ", () -> Json.read("2147483648", int.class));
    }

    private static void unions() {
        same("{\"kind\":\"card\",\"number\":\"1\"}", new Card("card", "1"), Payment.class);
        same("{\"kind\":\"voucher\",\"number\":\"1\"}", new Voucher("voucher", "1"), Payment.class);
        same("{\"iban\":\"D\"}", new Wire("D"), Payment.class);
        same("{\"iban\":\"D\",\"note\":1}", new WireWithNote("D", 1), Payment.class);
        same(
                "{\"fallback\":null,\"payment\":{\"iban\":\"D\"}}",
                new Bill(new Wire("D"), Optional.empty()),
                Bill.class);
        // A row can have any spelling and more columns.
        equal(new Voucher("voucher", "1"),
                Json.read("{ \"number\": \"1\", \"at\": 1.50, \"kind\": \"\\u0076oucher\" }", Payment.class));

        fails(INVALID, "at /payment", () -> Json.read("{\"payment\":{\"kind\":\"cash\"}}", Bill.class));
        fails(INVALID, "at /note in /payment",
                () -> Json.read("{\"payment\":{\"iban\":\"D\",\"note\":10}}", Bill.class));
        fails(INVALID, "JSON cannot tell", () -> ValueType.of("x", Same.class));
    }

    private static void recursion() {
        var tree = new Tree("a", List.of(new Tree("b", List.of())));
        same("{\"children\":[{\"children\":[],\"name\":\"b\"}],\"name\":\"a\"}", tree, Tree.class);
        same("{\"next\":{\"next\":null,\"value\":2},\"value\":1}",
                new Chain(1, Optional.of(new Chain(2, Optional.empty()))), Chain.class);
        same("{\"left\":{\"value\":1},\"right\":{\"left\":{\"value\":2},\"right\":{\"value\":3}}}",
                new Add(new Num(1), new Add(new Num(2), new Num(3))), Expression.class);

        fails(INVALID, "Loop contains itself", () -> ValueType.of("x", Loop.class));
        fails(INVALID, "Ping contains itself", () -> ValueType.of("x", Ping.class));
    }

    private static String schema(Class<?> type) {
        return Export.json(Schemas.schema(ValueType.of("x", type)));
    }

    private static String record(String... fields) {
        var out = new ArrayList<String>();
        for (int i = 0; i < fields.length; i += 2) {
            out.add("{\"name\":\"" + fields[i] + "\",\"type\":" + fields[i + 1] + "}");
        }
        return "{\"record\":{\"fields\":[" + String.join(",", out) + "]}}";
    }

    private static void schemas() {
        String text = "{\"text\":{}}";
        String whole = "{\"integer\":{\"minimum\":-2147483648,\"maximum\":2147483647}}";
        String line = record("sku", text, "units", whole);
        String none = "{\"scalar\":\"NULL\"}";
        equal(
                "{\"root\":" + record(
                        "counts", "{\"map\":{\"key\":" + text + ",\"value\":{\"list\":{\"item\":{\"union\":"
                                + "{\"options\":[{\"integer\":{}}," + none + "]}}}}}}",
                        "extra", "{\"scalar\":\"JSON\"}",
                        "gift", "{\"union\":{\"options\":[" + line + "," + none + "]}}",
                        "lines", "{\"list\":{\"item\":" + line + "}}",
                        "nothing", none,
                        "status", "{\"literal\":{\"values\":[\"\\\"OPEN\\\"\",\"\\\"paid\\\"\"]}}") + "}",
                schema(Order.class));
        equal(
                "{\"root\":" + record(
                        "code", "{\"text\":{\"min_length\":1,\"max_length\":3}}",
                        "flags", "{\"map\":{\"key\":{\"text\":{\"max_length\":2}},"
                                + "\"value\":{\"scalar\":\"BOOLEAN\"},\"min_length\":1}}",
                        "letter", "{\"literal\":{\"values\":[\"\\\"a\\\"\",\"\\\"b\\\"\"]}}",
                        "low", "{\"integer\":{\"minimum\":1}}",
                        "near", "{\"integer\":{\"minimum\":-5,\"maximum\":5}}",
                        "size", "{\"literal\":{\"values\":[\"10\",\"9\"]}}",
                        "tags", "{\"list\":{\"item\":{\"text\":{\"max_length\":1}},\"max_length\":2}}") + "}",
                schema(Limits.class));

        String tree = "\"definitions\":[{\"name\":\"Tree\",\"type\":"
                + record("children", "{\"list\":{\"item\":{\"ref\":\"Tree\"}}}", "name", text) + "}]}";
        equal("{\"root\":{\"ref\":\"Tree\"}," + tree, schema(Tree.class));
        equal(
                "{\"root\":{\"tuple\":{\"items\":[{\"ref\":\"Tree\"}]}}," + tree,
                Export.json(Schemas.arguments(ValueType.of("x", Tree.class))));
        equal("{\"ref\":\"Tree\"}", Export.json(Schemas.type(ValueType.of("x", Tree.class))));
        // The interface is recursive, and its records are written out.
        String expression = "{\"ref\":\"Expression\"}";
        equal(
                "{\"root\":" + expression + ",\"definitions\":[{\"name\":\"Expression\",\"type\":{\"union\":"
                        + "{\"options\":[" + record("value", "{\"integer\":{}}") + ","
                        + record("left", expression, "right", expression) + "]}}}]}",
                schema(Expression.class));
    }

    private static void models() {
        String line = "{\"additionalProperties\":false,\"properties\":{\"sku\":{\"type\":\"string\"},\"units\":"
                + "{\"maximum\":2147483647,\"minimum\":-2147483648,\"type\":\"integer\"}},"
                + "\"required\":[\"sku\",\"units\"],\"type\":\"object\"}";
        equal(line, Json.schema(ValueType.of("x", Line.class)));
        equal(
                "{\"$defs\":{\"Tree\":TREE},\"additionalProperties\":false,PROPERTIES}"
                        .replace("TREE", "{\"additionalProperties\":false,PROPERTIES}")
                        .replace("PROPERTIES", "\"properties\":{\"children\":{\"items\":{\"$ref\":\"#/$defs/Tree\"},"
                                + "\"type\":\"array\"},\"name\":{\"type\":\"string\"}},"
                                + "\"required\":[\"children\",\"name\"],\"type\":\"object\""),
                Json.schema(ValueType.of("x", Tree.class)));
        equal("{\"items\":{},\"type\":\"array\"}", Json.schema(ValueType.of("x", Object[].class)));

        var bill = ValueType.of("x", Bill.class);
        equal(List.of(), Json.problems("{\"fallback\":null,\"payment\":{\"iban\":\"D\"}}", bill));
        var problems = Json.problems("{\"fallback\":1,\"payment\":{\"iban\":\"D\",\"note\":10}}", bill);
        equal(2, problems.size());
        equal(true, problems.getFirst().startsWith("fallback: expected an object with the fields "));
        equal("payment.note: expected an integer from -9223372036854775808 to 9", problems.getLast());
        equal(
                List.of("children[0].name: this field is required"),
                Json.problems("{\"children\":[{\"children\":[]}],\"name\":\"a\"}", ValueType.of("x", Tree.class)));
    }

    private static void keys() {
        Key.field("status").check("x", ValueType.of("x", Order.class));
        Key.fields("near", "letter", "code", "size").check("x", ValueType.of("x", Limits.class));
        Key.self().check("x", ValueType.of("x", Status.class));
        Key.self().check("x", ValueType.of("x", int.class));
        equal(List.of("a", "b"), List.copyOf(Key.fields("a", "b").identity().getFieldsList()));
        fails(INVALID, "gift must be text or an integer",
                () -> Key.field("gift").check("x", ValueType.of("x", Order.class)));
        // Every record needs the field.
        fails(INVALID, "no field kind", () -> Key.field("kind").check("x", ValueType.of("x", Payment.class)));
        Key.field("iban").check("x", ValueType.of("x", Transfer.class));
    }

    private static void rejected() {
        Map.of(
                BadLength.class, "x.value: @Length is for",
                BadRange.class, "x.value: @Range is for",
                BadLiteral.class, "x.value: @OneOf needs text",
                NoInteger.class, "x.value: no integer fits",
                BadKeys.class, "x.value: the keys of a map are String",
                Nested.class, "x.value: an empty Optional is null",
                Wild.class, "x.value[]: ? extends",
                Twice.class, "two constants have the wire value B",
                List.class, "without its type arguments").forEach(
                        (type, message) -> fails(INVALID, message, () -> ValueType.of("x", type)));
        equal(Collections.emptyList(), Json.read("[]", Object.class));
    }
}
