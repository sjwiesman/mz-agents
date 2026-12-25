package com.materialize.workflows;

import static com.materialize.workflows.Tests.equal;
import static com.materialize.workflows.Tests.fails;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** The keywords that {@link SchemaJson} gives a model. */
public final class SchemaJsonTest {
    @Inline
    public record Code(@SchemaJson("{\"pattern\":\"^[a-z]+$\"}") String text) {}

    public record Quote(
            @SchemaJson("""
                    {"pattern": "^[A-Z]{3}$"}""") @Length(max = 3) String currency,
            @SchemaJson("""
                    {"multipleOf": 0.5, "minimum": 0}""") double weight,
            @SchemaJson("{\"maximum\":10}") @Range(min = 1, max = 99) long units,
            @SchemaJson("{\"minimum\":0,\"multipleOf\":0.01}") BigDecimal price,
            @SchemaJson("{\"pattern\":\"^x\"}") Optional<String> note,
            List<Code> codes) {}

    public record Part(String name) {}

    @Title
    public record Titled(
            @Description("before") @SchemaJson("{\"description\":\"after\",\"title\":\"Own\"}") String text,
            @SchemaJson("{\"examples\":[2]}") @DefaultJson("1") long count,
            @SchemaJson("{\"examples\":[{\"name\":\"a\"}]}") Part part) {}

    @Inline
    public record Amount(
            @SchemaJson("{\"anyOf\":[{\"type\":\"string\"},{\"type\":\"number\"}]}") BigDecimal value) {}

    public record Tip(Optional<Amount> amount) {}

    public record NotJson(@SchemaJson("pattern") String text) {}

    public record NotObject(@SchemaJson("[]") String text) {}

    public record Twice(@SchemaJson("{\"minimum\":1,\"minimum\":2}") long units) {}

    public record WithDefault(@SchemaJson("{\"default\":1}") long units) {}

    public record WithReference(@SchemaJson("{\"$ref\":\"#/$defs/Part\"}") Part part) {}

    public record WithDefinitions(@SchemaJson("{\"$defs\":{}}") Part part) {}

    public record NoOptions(@SchemaJson("{\"anyOf\":[]}") String text) {}

    public record WrongOption(@SchemaJson("{\"anyOf\":[{\"type\":\"string\"},1]}") String text) {}

    private SchemaJsonTest() {}

    static void register(Tests tests) {
        tests.test("schema keywords extend and replace those of a component", SchemaJsonTest::keywords);
        tests.test("schema keywords combine with titles, defaults and references", SchemaJsonTest::titled);
        tests.test("schema keywords leave the portable checks as they are", SchemaJsonTest::checks);
        tests.test("schema keywords are a JSON object without reserved names", SchemaJsonTest::invalid);
    }

    private static Map<String, String> properties(Class<?> type) {
        String schema = ModelSchema.output(type, ValueType.of("x", type));
        return Json.members(Json.members(schema).get("properties"));
    }

    private static void keywords() {
        var expected = Map.of(
                "currency", "{\"maxLength\":3,\"pattern\":\"^[A-Z]{3}$\",\"type\":\"string\"}",
                "weight", "{\"minimum\":0,\"multipleOf\":0.5,\"type\":\"number\"}",
                "units", "{\"maximum\":10,\"minimum\":1,\"type\":\"integer\"}",
                "price", "{\"anyOf\":[{\"type\":\"number\"},{\"type\":\"string\"}],\"minimum\":0,\"multipleOf\":0.01}",
                "note", "{\"anyOf\":[{\"type\":\"string\"},{\"type\":\"null\"}],\"pattern\":\"^x\"}",
                "codes", "{\"items\":{\"pattern\":\"^[a-z]+$\",\"type\":\"string\"},\"type\":\"array\"}");
        equal(expected, properties(Quote.class));
        var tool = Tool.builder("quote", "Quote.", Quote.class, String.class).build();
        equal(true, tool.spec().contains(expected.get("currency")));

        // The replaced options join those of the Optional.
        equal(
                "{\"anyOf\":[{\"type\":\"string\"},{\"type\":\"number\"},{\"type\":\"null\"}]}",
                properties(Tip.class).get("amount"));
    }

    private static void titled() {
        equal(
                Map.of(
                        "text", "{\"description\":\"after\",\"title\":\"Own\",\"type\":\"string\"}",
                        "count", "{\"default\":1,\"examples\":[2],\"title\":\"Count\",\"type\":\"integer\"}",
                        "part", "{\"$ref\":\"#/$defs/Part\",\"examples\":[{\"name\":\"a\"}]}"),
                properties(Titled.class));
    }

    private static void checks() {
        var type = ValueType.of("x", Quote.class);
        String json = "{\"codes\":[\"A\"],\"currency\":\"eur\",\"note\":\"y\",\"price\":\"-0.001\",\"units\":50,"
                + "\"weight\":-0.3}";
        // No keyword is checked, not even a maximum that is lower than that of the type.
        equal(List.of(), Json.problems(ModelSchema.arguments(Quote.class, json), type));
        equal(
                List.of("units: expected an integer from 1 to 99"),
                Json.problems(ModelSchema.arguments(Quote.class, json.replace("50", "100")), type));
    }

    private static void invalid() {
        var error = IllegalArgumentException.class;
        fails(error, "NotJson.text: @SchemaJson is not a JSON value", () -> properties(NotJson.class));
        fails(error, "NotObject.text: @SchemaJson is not a JSON object", () -> properties(NotObject.class));
        fails(error, "Twice.units: @SchemaJson is not a JSON value", () -> properties(Twice.class));
        fails(error, "@SchemaJson cannot set default", () -> properties(WithDefault.class));
        fails(error, "@SchemaJson cannot set $ref", () -> properties(WithReference.class));
        fails(error, "@SchemaJson cannot set $defs", () -> properties(WithDefinitions.class));
        fails(error, "@SchemaJson: anyOf is not a list of objects", () -> properties(NoOptions.class));
        fails(error, "@SchemaJson: anyOf is not a list of objects", () -> properties(WrongOption.class));
        fails(error, "NotJson.text", () -> Tool.builder("t", "T.", NotJson.class, String.class).build());
    }
}
