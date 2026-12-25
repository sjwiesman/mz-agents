package com.materialize.workflows;

import static com.materialize.workflows.Tests.equal;
import static com.materialize.workflows.Tests.fails;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** The schemas that a model gets and the defaults of what it leaves out. */
public final class ModelSchemaTest {
    public record Nothing() {}

    @Title
    public record TitledNothing() {}

    public record Plain(String zone, long boxes) {}

    public enum Speed {
        @WireValue("slow")
        SLOW,
        @WireValue("fast")
        FAST
    }

    @Description("One line.")
    public record Line(@WireName("sku_code") String skuCode, @DefaultJson("1") @Range(min = 1, max = 9) long units) {}

    @Title
    public record Order(
            @WireName("order_id") @Description("The id") String id,
            Speed speed,
            @Description("What to send") Line line,
            Optional<Line> extra,
            @DefaultJson("null") Optional<String> note,
            BigDecimal price,
            @OneOf("only") String kind,
            @OneOf({"b", "a"}) String grade,
            Map<String, Object> more,
            @DefaultJson("[]") @Length(max = 2) List<Line> lines,
            @Title("Weight in kg") double fooBar2x) {}

    public record Box(Line line, String id) {}

    @Title
    public record Tree(String name, @DefaultJson("[]") List<Tree> children) {}

    public record Search(
            String place,
            @DefaultJson("10") int limit,
            @DefaultJson("{\"skuCode\":\"unused\",\"sku_code\":\"A\"}") Loose first) {}

    public record Loose(
            @WireName("sku_code") String code, @DefaultJson("\"x\"") String skuCode, @DefaultJson("2") double weight) {}

    public sealed interface Payment {}

    public record Card(@OneOf("card") String kind, @DefaultJson("1") long tries) implements Payment {}

    public record Transfer(@OneOf("transfer") String kind, @DefaultJson("2") long tries) implements Payment {}

    public record Bill(Payment payment, Optional<BigDecimal> tip, Map<String, Line> lines) {}

    @Tuple
    public record Point(double x, double y) {}

    public record Leg(Point from) {}

    public record WrongType(@DefaultJson("\"ten\"") long limit) {}

    public record OutOfRange(@DefaultJson("10") @Range(max = 9) long limit) {}

    public record NotJson(@DefaultJson("ten") String limit) {}

    public record Endless(@DefaultJson("{}") Optional<Endless> next) {}

    public record Picky(long units) {
        public Picky {
            if (units < 0) {
                throw new IllegalArgumentException("negative");
            }
        }
    }

    public record Rejected(@DefaultJson("{\"units\":-1}") Picky picky) {}

    private static final String LINE = "{\"additionalProperties\":false,\"description\":\"One line.\",\"properties\":"
            + "{\"sku_code\":{\"type\":\"string\"},"
            + "\"units\":{\"default\":1,\"maximum\":9,\"minimum\":1,\"type\":\"integer\"}},"
            + "\"required\":[\"sku_code\"],\"type\":\"object\"}";

    private ModelSchemaTest() {}

    static void register(Tests tests) {
        tests.test("a model schema has no derived titles unless a type asks for them", ModelSchemaTest::plain);
        tests.test("a model schema has the form of each scalar", ModelSchemaTest::scalars);
        tests.test("a model schema has the limits of each component", ModelSchemaTest::limits);
        tests.test("a titled model schema has the form of pydantic", ModelSchemaTest::titled);
        tests.test("a recursive type refers to its definition", ModelSchemaTest::recursive);
        tests.test("a tool can have no arguments", ModelSchemaTest::empty);
        tests.test("a missing argument gets its default at every level", ModelSchemaTest::defaults);
        tests.test("a default has the type of its component", ModelSchemaTest::invalid);
    }

    private static String parameters(Class<?> type) {
        return ModelSchema.parameters(type, (ValueType.Struct) ValueType.of("x", type));
    }

    private static String output(Class<?> type) {
        return ModelSchema.output(type, ValueType.of("x", type));
    }

    private static void plain() {
        // Every field is required, in the order of the names. There are no titles or definitions.
        equal(
                Map.of(
                        "additionalProperties", "false",
                        "properties", "{\"boxes\":{\"type\":\"integer\"},\"zone\":{\"type\":\"string\"}}",
                        "required", "[\"boxes\",\"zone\"]",
                        "type", "\"object\""),
                Json.members(output(Plain.class)));
        equal(output(Plain.class), parameters(Plain.class));
        equal(
                "{\"$defs\":{\"Line\":" + LINE + "},\"additionalProperties\":false,\"properties\":"
                        + "{\"id\":{\"type\":\"string\"},\"line\":{\"$ref\":\"#/$defs/Line\"}},"
                        + "\"required\":[\"id\",\"line\"],\"type\":\"object\"}",
                output(Box.class));
        var leg = Json.members(Json.members(output(Leg.class)).get("properties"));
        equal(
                "{\"maxItems\":2,\"minItems\":2,\"prefixItems\":[{\"type\":\"number\"},{\"type\":\"number\"}],"
                        + "\"type\":\"array\"}",
                leg.get("from"));
        var bill = Json.members(Json.members(output(Bill.class)).get("properties"));
        equal("{\"anyOf\":[{\"$ref\":\"#/$defs/Card\"},{\"$ref\":\"#/$defs/Transfer\"}]}", bill.get("payment"));
        equal("{\"anyOf\":[{\"type\":\"number\"},{\"type\":\"string\"},{\"type\":\"null\"}]}", bill.get("tip"));
    }

    private static void scalars() {
        equal("{\"type\":\"string\"}", output(String.class));
        equal("{\"type\":\"integer\"}", output(long.class));
        equal("{\"maximum\":2147483647,\"minimum\":-2147483648,\"type\":\"integer\"}", output(int.class));
        equal("{\"type\":\"number\"}", output(double.class));
        equal("{\"type\":\"boolean\"}", output(boolean.class));
        equal("{\"anyOf\":[{\"type\":\"number\"},{\"type\":\"string\"}]}", output(BigDecimal.class));
        equal("{\"format\":\"date-time\",\"type\":\"string\"}", output(Instant.class));
        equal("{\"type\":\"null\"}", output(Void.class));
        // An Object can be any value.
        equal("{}", output(Object.class));
        equal("{\"items\":{},\"type\":\"array\"}", output(Object[].class));
    }

    private static void limits() {
        var expected = Map.of(
                "code", "{\"maxLength\":3,\"minLength\":1,\"type\":\"string\"}",
                "tags", "{\"items\":{\"maxLength\":1,\"type\":\"string\"},\"maxItems\":2,\"type\":\"array\"}",
                "low", "{\"minimum\":1,\"type\":\"integer\"}",
                "near", "{\"maximum\":5,\"minimum\":-5,\"type\":\"integer\"}",
                "letter", "{\"enum\":[\"b\",\"a\"],\"type\":\"string\"}",
                "size", "{\"enum\":[10,9],\"type\":\"integer\"}",
                "flags", "{\"additionalProperties\":{\"type\":\"boolean\"},\"minProperties\":1,"
                        + "\"propertyNames\":{\"maxLength\":2},\"type\":\"object\"}");
        equal(expected, Json.members(Json.members(output(ValuesTest.Limits.class)).get("properties")));
    }

    private static void titled() {
        var schema = Json.members(output(Order.class));
        equal(List.of("$defs", "properties", "required", "title", "type"), List.copyOf(schema.keySet()));
        equal("\"Order\"", schema.get("title"));
        equal(
                "[\"order_id\",\"speed\",\"line\",\"extra\",\"price\",\"kind\",\"grade\",\"more\",\"fooBar2x\"]",
                schema.get("required"));
        equal(
                "{\"Line\":{\"description\":\"One line.\",\"properties\":"
                        + "{\"sku_code\":{\"title\":\"Sku Code\",\"type\":\"string\"},"
                        + "\"units\":{\"default\":1,\"maximum\":9,\"minimum\":1,\"title\":\"Units\","
                        + "\"type\":\"integer\"}},\"required\":[\"sku_code\"],\"title\":\"Line\",\"type\":\"object\"},"
                        + "\"Speed\":{\"enum\":[\"slow\",\"fast\"],\"title\":\"Speed\",\"type\":\"string\"}}",
                schema.get("$defs"));
        var expected = Map.ofEntries(
                Map.entry("order_id", "{\"description\":\"The id\",\"title\":\"Order Id\",\"type\":\"string\"}"),
                Map.entry("speed", "{\"$ref\":\"#/$defs/Speed\"}"),
                Map.entry("line", "{\"$ref\":\"#/$defs/Line\",\"description\":\"What to send\"}"),
                Map.entry("extra", "{\"anyOf\":[{\"$ref\":\"#/$defs/Line\"},{\"type\":\"null\"}]}"),
                Map.entry(
                        "note",
                        "{\"anyOf\":[{\"type\":\"string\"},{\"type\":\"null\"}],\"default\":null,\"title\":\"Note\"}"),
                Map.entry("price", "{\"anyOf\":[{\"type\":\"number\"},{\"type\":\"string\"}],\"title\":\"Price\"}"),
                Map.entry("kind", "{\"const\":\"only\",\"title\":\"Kind\",\"type\":\"string\"}"),
                Map.entry("grade", "{\"enum\":[\"b\",\"a\"],\"title\":\"Grade\",\"type\":\"string\"}"),
                Map.entry("more", "{\"additionalProperties\":true,\"title\":\"More\",\"type\":\"object\"}"),
                Map.entry(
                        "lines",
                        "{\"default\":[],\"items\":{\"$ref\":\"#/$defs/Line\"},\"maxItems\":2,\"title\":\"Lines\","
                                + "\"type\":\"array\"}"),
                Map.entry("fooBar2x", "{\"title\":\"Weight in kg\",\"type\":\"number\"}"));
        equal(expected, Json.members(schema.get("properties")));

        // The name of a tool stands in for the title of its arguments.
        var arguments = Json.members(parameters(Order.class));
        equal(false, arguments.containsKey("title"));
        equal("false", arguments.get("additionalProperties"));
        equal(schema.get("properties"), arguments.get("properties"));
    }

    private static void recursive() {
        String body = "\"properties\":{\"children\":{\"default\":[],\"items\":{\"$ref\":\"#/$defs/Tree\"},"
                + "\"title\":\"Children\",\"type\":\"array\"},\"name\":{\"title\":\"Name\",\"type\":\"string\"}},"
                + "\"required\":[\"name\"],";
        String definitions = "{\"$defs\":{\"Tree\":{" + body + "\"title\":\"Tree\",\"type\":\"object\"}},";
        equal(definitions + "\"$ref\":\"#/$defs/Tree\"}", output(Tree.class));
        // Tool arguments are an object and not a reference.
        equal(definitions + "\"additionalProperties\":false," + body + "\"type\":\"object\"}", parameters(Tree.class));

        // Without titles the definition also rejects other fields.
        var plain = Json.members(output(ValuesTest.Tree.class));
        equal("\"#/$defs/Tree\"", plain.get("$ref"));
        var definition = Json.members(Json.members(plain.get("$defs")).get("Tree"));
        equal("false", definition.get("additionalProperties"));
        equal("[\"children\",\"name\"]", definition.get("required"));
        equal(
                "{\"items\":{\"$ref\":\"#/$defs/Tree\"},\"type\":\"array\"}",
                Json.members(definition.get("properties")).get("children"));
        var arguments = Json.members(parameters(ValuesTest.Tree.class));
        equal(false, arguments.containsKey("$ref"));
        equal(definition.get("properties"), arguments.get("properties"));
    }

    private static void empty() {
        equal(
                "{\"additionalProperties\":false,\"properties\":{},\"type\":\"object\"}",
                parameters(TitledNothing.class));
        var tool = Tool.builder("free", "List free docks.", Nothing.class, String.class).build();
        equal(
                "{\"description\":\"List free docks.\",\"name\":\"free\",\"parameters\":"
                        + "{\"additionalProperties\":false,\"properties\":{},\"required\":[],\"type\":\"object\"}}",
                tool.spec());
        equal(new Nothing(), Json.read(ModelSchema.arguments(Nothing.class, "{}"), Nothing.class));
    }

    private static void defaults() {
        String loose = "{\"skuCode\":\"unused\",\"sku_code\":\"A\",\"weight\":2.0}";
        String search = ModelSchema.arguments(Search.class, "{\"place\":\"Rome\"}");
        equal("{\"first\":" + loose + ",\"limit\":10,\"place\":\"Rome\"}", search);
        equal(new Search("Rome", 10, new Loose("A", "unused", 2)), Json.read(search, Search.class));
        // The model reads the default that the handler gets.
        var tool = Tool.builder("search", "Search.", Search.class, String.class).build();
        equal(true, tool.spec().contains("\"first\":{\"$ref\":\"#/$defs/Loose\",\"default\":" + loose + "}"));
        equal(true, tool.spec().contains("\"required\":[\"place\"]"));

        equal(
                "{\"lines\":{\"a\":{\"sku_code\":\"A\",\"units\":1}},\"payment\":{\"kind\":\"transfer\",\"tries\":2},"
                        + "\"tip\":\"1.5\"}",
                ModelSchema.arguments(
                        Bill.class,
                        "{\"lines\":{\"a\":{\"sku_code\":\"A\"}},\"payment\":{\"kind\":\"transfer\"},\"tip\":1.5}"));
        equal(
                "{\"children\":[{\"children\":[],\"name\":\"b\"}],\"name\":\"a\"}",
                ModelSchema.arguments(Tree.class, "{\"children\":[{\"name\":\"b\"}],\"name\":\"a\"}"));

        // What does not fit stays for the check, which tells the model.
        var type = ValueType.of("x", Search.class);
        equal(
                List.of("place: this field is required", "town: there is no such field"),
                Json.problems(ModelSchema.arguments(Search.class, "{\"town\":\"Rome\"}"), type));
        equal("[1]", ModelSchema.arguments(Search.class, "[1]"));
        String wrong = "{\"first\":3,\"limit\":null,\"place\":\"Rome\"}";
        equal(wrong, ModelSchema.arguments(Search.class, wrong));
    }

    private static void invalid() {
        var error = IllegalArgumentException.class;
        fails(error, "WrongType.limit: @DefaultJson: value: expected an integer", () -> parameters(WrongType.class));
        fails(error, "OutOfRange.limit: @DefaultJson: value: expected an integer", () -> output(OutOfRange.class));
        fails(error, "NotJson.limit: @DefaultJson is not a JSON value", () -> parameters(NotJson.class));
        fails(error, "Endless.next: @DefaultJson contains itself", () -> parameters(Endless.class));
        fails(error, "Picky rejects its fields", () -> parameters(Rejected.class));
        fails(error, "WrongType.limit", () -> Tool.builder("t", "T.", WrongType.class, String.class).build());
    }
}
