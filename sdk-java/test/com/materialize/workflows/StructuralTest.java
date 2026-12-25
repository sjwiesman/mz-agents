package com.materialize.workflows;

import static com.materialize.workflows.Tests.equal;
import static com.materialize.workflows.Tests.fails;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** Tuples, unions of values that are not records in JSON, and literals of every scalar type. */
public final class StructuralTest {
    private static final Class<IllegalArgumentException> INVALID = IllegalArgumentException.class;
    private static final String TEXT = "{\"text\":{}}";
    private static final String INTEGER = "{\"integer\":{}}";

    /** The names are in reverse order, so sorting them would show. */
    @Tuple
    public record Pair(String z, long a) {}

    @Tuple
    public record None() {}

    public record Holder(Pair pair, List<Pair> all, Optional<Pair> last) {}

    @Tuple
    public record Node(String name, List<Node> children) {}

    @Tuple
    public record Endless(Endless next) {}

    @Tuple
    public record Renamed(@WireName("other") long value) {}

    @Tuple
    @Inline
    public record Both(long value) {}

    @Tuple
    public enum Constant {
        ONE
    }

    public sealed interface Id permits TextId, NumberId, NamedId {}

    @Inline
    public record TextId(@Length(min = 1) String text) implements Id {}

    @Inline
    public record NumberId(long number) implements Id {}

    public record NamedId(String name) implements Id {}

    public record Ids(Id one, List<Id> all, Optional<Id> maybe) {}

    /** The elements or the length tell these apart. */
    public sealed interface Figure permits Circle, Square, Box {}

    @Tuple
    public record Circle(@OneOf("circle") String kind, double size) implements Figure {}

    @Tuple
    public record Square(@OneOf("square") String kind, double size) implements Figure {}

    @Tuple
    public record Box(String kind, double width, double height) implements Figure {}

    public sealed interface SameTuple permits First, Second {}

    @Tuple
    public record First(String value) implements SameTuple {}

    @Tuple
    public record Second(String value) implements SameTuple {}

    public sealed interface TupleOrList permits One, Many {}

    @Tuple
    public record One(String value) implements TupleOrList {}

    @Inline
    public record Many(List<String> values) implements TupleOrList {}

    public sealed interface RecordOrMap permits Plain, Table {}

    public record Plain(long value) implements RecordOrMap {}

    @Inline
    public record Table(Map<String, Long> values) implements RecordOrMap {}

    public sealed interface Only permits OnlyText {}

    @Inline
    public record OnlyText(String text) implements Only {}

    public record Onlys(Only one, Optional<Only> maybe) {}

    /** An option can stand for another union. */
    public sealed interface Outer permits OfId, Switched {}

    @Inline
    public record OfId(Id id) implements Outer {}

    @Inline
    public record Switched(boolean on) implements Outer {}

    public sealed interface Cyclic permits Again, Leaf {}

    @Inline
    public record Again(Cyclic value) implements Cyclic {}

    @Inline
    public record Leaf(String text) implements Cyclic {}

    public sealed interface OnlyItself permits Itself {}

    @Inline
    public record Itself(OnlyItself value) implements OnlyItself {}

    /** A list in between makes the recursion valid. */
    public sealed interface Tree permits Branch, Tip {}

    @Inline
    public record Branch(List<Tree> trees) implements Tree {}

    @Inline
    public record Tip(String text) implements Tree {}

    public sealed interface Nullable permits Nothing, Something {}

    @Inline
    public record Nothing(Void nothing) implements Nullable {}

    @Inline
    public record Something(String text) implements Nullable {}

    public record MaybeNullable(Optional<Nullable> value) {}

    public sealed interface Reading permits Level, Off {}

    @Inline
    public record Level(double value) implements Reading {}

    @Inline
    public record Off(boolean value) implements Reading {}

    public sealed interface Price permits Amount, Free {}

    @Inline
    public record Amount(BigDecimal value) implements Price {}

    @Inline
    public record Free(boolean value) implements Price {}

    public record Literals(
            @OneOf(booleans = true) boolean on,
            @OneOf(numbers = {2, 0.5}) double rate,
            List<@OneOf(booleans = {true, false}) Boolean> all) {}

    public sealed interface Outcome permits Done, Failed {}

    public record Done(@OneOf(booleans = true) boolean ok, String detail) implements Outcome {}

    public record Failed(@OneOf(booleans = false) boolean ok, String detail) implements Outcome {}

    public sealed interface Scale permits Half, Double2 {}

    public record Half(@OneOf(numbers = 0.5) double scale) implements Scale {}

    public record Double2(@OneOf(numbers = 2) double scale) implements Scale {}

    public sealed interface SameAmount permits WholeOne, NumberOne {}

    public record WholeOne(@OneOf(integers = 1) long value) implements SameAmount {}

    public record NumberOne(@OneOf(numbers = 1) double value) implements SameAmount {}

    public record NotFinite(@OneOf(numbers = Double.NaN) double value) {}

    public record WrongKind(@OneOf(integers = 1) double value) {}

    public record TwoKinds(@OneOf(booleans = true, integers = 1) boolean value) {}

    public record Twice(@OneOf(numbers = {1, 1.0}) double value) {}

    public record NoLiteral(@OneOf("1.5") BigDecimal value) {}

    private StructuralTest() {}

    static void register(Tests tests) {
        tests.test("a tuple is an array of its components in their order", StructuralTest::tuples);
        tests.test("the schema of a tuple has a type for each position", StructuralTest::tupleSchemas);
        tests.test("a malformed tuple type is rejected", StructuralTest::tupleMistakes);
        tests.test("a sealed interface permits values of different kinds", StructuralTest::unions);
        tests.test("options that JSON cannot tell apart are rejected", StructuralTest::ambiguous);
        tests.test("an option can be recursive if its values end", StructuralTest::recursion);
        tests.test("choosing an option keeps every digit of a number", StructuralTest::exact);
        tests.test("numbers and booleans have literals", StructuralTest::literals);
        tests.test("a malformed literal is rejected", StructuralTest::literalMistakes);
        tests.test("only text and integers identify a target", StructuralTest::keys);
    }

    private static void tuples() {
        same("[\"k\",1]", new Pair("k", 1), Pair.class);
        same("[]", new None(), None.class);
        same(
                "{\"all\":[[\"a\",1],[\"b\",2]],\"last\":null,\"pair\":[\"k\",3]}",
                new Holder(new Pair("k", 3), List.of(new Pair("a", 1), new Pair("b", 2)), Optional.empty()),
                Holder.class);
        same("[\"a\",[[\"b\",[]]]]", new Node("a", List.of(new Node("b", List.of()))), Node.class);
        equal("{\"p\":[\"k\",1]}", Json.write(Map.of("p", new Pair("k", 1)), Object.class));

        // A tuple is one argument, unlike the components of an @Arguments record.
        equal("[[\"k\",1]]", Json.writeArguments(new Pair("k", 1), Pair.class));
        equal(new Pair("k", 1), Json.readArguments("[[\"k\", 1]]", Pair.class));
        fails(INVALID, "", () -> Json.readArguments("[\"k\",1]", Pair.class));

        for (String wrong : List.of("[]", "[\"k\"]", "[\"k\",1,2]", "[1,\"k\"]", "{\"z\":\"k\",\"a\":1}", "null")) {
            fails(INVALID, "expected ", () -> Json.read(wrong, Pair.class));
        }
        fails(INVALID, "at /pair/1", () -> Json.read("{\"pair\":[\"k\",true]}", Holder.class));
        fails(INVALID, "null is not", () -> Json.write(new Pair(null, 1), Pair.class));

        var type = ValueType.of("x", Pair.class);
        equal(List.of(), Json.problems("[\"k\",1]", type));
        equal(List.of("value: expected a list of exactly 2 items"), Json.problems("[\"k\"]", type));
        equal(List.of("[1]: expected an integer of at most 64 bits"), Json.problems("[\"k\",true]", type));
    }

    private static void tupleSchemas() {
        String pair = items(TEXT, INTEGER);
        equal("{\"root\":" + pair + "}", schema(Pair.class));
        equal("{\"root\":{\"tuple\":{}}}", schema(None.class));
        equal("{\"root\":" + items(pair) + "}", Export.json(Schemas.arguments(ValueType.of("x", Pair.class))));
        equal(
                "{\"root\":{\"ref\":\"Node\"},\"definitions\":[{\"name\":\"Node\",\"type\":"
                        + items(TEXT, "{\"list\":{\"item\":{\"ref\":\"Node\"}}}") + "}]}",
                schema(Node.class));
        equal(
                "{\"maxItems\":2,\"minItems\":2,\"prefixItems\":[{\"type\":\"string\"},{\"type\":\"integer\"}],"
                        + "\"type\":\"array\"}",
                model(Pair.class));
        equal("{\"maxItems\":0,\"minItems\":0,\"type\":\"array\"}", model(None.class));
        // A recursive tuple is a definition, and its elements refer to it.
        var node = Json.members(model(Node.class));
        equal("\"#/$defs/Node\"", node.get("$ref"));
        equal(
                "[{\"type\":\"string\"},{\"items\":{\"$ref\":\"#/$defs/Node\"},\"type\":\"array\"}]",
                Json.members(Json.members(node.get("$defs")).get("Node")).get("prefixItems"));
    }

    private static void tupleMistakes() {
        fails(INVALID, "Endless contains itself", () -> ValueType.of("x", Endless.class));
        fails(INVALID, "@WireName", () -> ValueType.of("x", Renamed.class));
        fails(INVALID, "one at most", () -> ValueType.of("x", Both.class));
        fails(INVALID, "are for records", () -> ValueType.of("x", Constant.class));
        fails(INVALID, "a row is", () -> ValueType.row("x", Pair.class));
    }

    private static void unions() {
        same("\"k\"", new TextId("k"), Id.class);
        same("7", new NumberId(7), Id.class);
        same("{\"name\":\"k\"}", new NamedId("k"), Id.class);
        same(
                "{\"all\":[1,\"b\"],\"maybe\":null,\"one\":{\"name\":\"a\"}}",
                new Ids(new NamedId("a"), List.of(new NumberId(1), new TextId("b")), Optional.empty()),
                Ids.class);
        same("[\"circle\",1.5]", new Circle("circle", 1.5), Figure.class);
        same("[\"square\",1.5]", new Square("square", 1.5), Figure.class);
        same("[\"circle\",1.5,2.0]", new Box("circle", 1.5, 2), Figure.class);
        same("7", new OfId(new NumberId(7)), Outer.class);
        same("true", new Switched(true), Outer.class);
        same("null", new Nothing(null), Nullable.class);
        same("\"k\"", new Something("k"), Nullable.class);
        // An interface with one record has the form of that record.
        same("\"k\"", new OnlyText("k"), Only.class);
        same("{\"maybe\":\"b\",\"one\":\"a\"}",
                new Onlys(new OnlyText("a"), Optional.of(new OnlyText("b"))), Onlys.class);

        equal(
                "{\"root\":" + union("{\"text\":{\"min_length\":1}}", INTEGER,
                        "{\"record\":{\"fields\":[{\"name\":\"name\",\"type\":" + TEXT + "}]}}") + "}",
                schema(Id.class));
        fails(INVALID, "has this value at /one", () -> Json.read("{\"one\":true}", Ids.class));
        fails(INVALID, "in /one", () -> Json.read("{\"one\":\"\"}", Ids.class));
        fails(INVALID, "", () -> Json.readArguments("[]", Id.class));
        fails(INVALID, "null is not", () -> Json.write(null, Id.class));

        var type = ValueType.of("x", Id.class);
        equal(List.of(), Json.problems("7", type));
        equal(List.of("value: expected text of at least 1 characters"), Json.problems("\"\"", type));
        equal(1, Json.problems("true", type).size());
    }

    private static void ambiguous() {
        for (var type : List.of(SameTuple.class, TupleOrList.class, RecordOrMap.class, SameAmount.class)) {
            fails(INVALID, "JSON cannot tell", () -> ValueType.of("x", type));
        }
        // An empty Optional and the option for null would look the same.
        fails(INVALID, "cannot be null too", () -> ValueType.of("x", MaybeNullable.class));
    }

    private static void recursion() {
        same("[\"a\",[\"b\"],[]]",
                new Branch(List.of(new Tip("a"), new Branch(List.of(new Tip("b"))), new Branch(List.of()))),
                Tree.class);
        fails(INVALID, "Cyclic is an option of itself", () -> ValueType.of("x", Cyclic.class));
        fails(INVALID, "OnlyItself contains itself", () -> ValueType.of("x", OnlyItself.class));
    }

    private static void exact() {
        equal(new Level(1), Json.read("1", Reading.class));
        equal(new Level(-0.0), Json.read("-0", Reading.class));
        equal(new Level(-0.0), Json.read("-0.0", Reading.class));
        fails(INVALID, "a double cannot hold", () -> Json.read("9007199254740993", Reading.class));
        for (String digits : List.of("12345678901234567890", "12345678901234567890.10", "0.10")) {
            equal(new Amount(new BigDecimal(digits)), Json.read(digits, Price.class));
        }
        same("\"1.50\"", new Amount(new BigDecimal("1.50")), Price.class);
    }

    private static void literals() {
        same("{\"all\":[false],\"on\":true,\"rate\":0.5}", new Literals(true, 0.5, List.of(false)), Literals.class);
        // A row can spell the number as an integer.
        equal(new Literals(true, 2, List.of()), Json.read("{\"all\":[],\"on\":true,\"rate\":2}", Literals.class));
        equal(
                "{\"root\":{\"record\":{\"fields\":["
                        + "{\"name\":\"all\",\"type\":{\"list\":{\"item\":{\"literal\":{\"values\":[\"false\",\"true\"]}}}}},"
                        + "{\"name\":\"on\",\"type\":{\"literal\":{\"values\":[\"true\"]}}},"
                        + "{\"name\":\"rate\",\"type\":{\"literal\":{\"values\":[\"0.5\",\"2.0\"]}}}]}}}",
                schema(Literals.class));
        var type = ValueType.of("x", Literals.class);
        // A model gets the values in the order of the source.
        var properties = Json.members(Json.members(model(Literals.class)).get("properties"));
        equal("{\"const\":true,\"type\":\"boolean\"}", properties.get("on"));
        equal("{\"enum\":[2.0,0.5],\"type\":\"number\"}", properties.get("rate"));
        equal("{\"items\":{\"enum\":[true,false],\"type\":\"boolean\"},\"type\":\"array\"}", properties.get("all"));
        equal(
                List.of("on: expected one of true", "rate: expected one of 0.5, 2.0"),
                Json.problems("{\"all\":[],\"on\":false,\"rate\":1.0}", type));

        fails(INVALID, "at /on", () -> Json.read("{\"on\":false}", Literals.class));
        fails(INVALID, "at /on", () -> Json.read("{\"on\":\"true\"}", Literals.class));
        fails(INVALID, "at /rate", () -> Json.read("{\"rate\":0.25}", Literals.class));
        fails(INVALID, "expected one of 0.5, 2.0",
                () -> Json.write(new Literals(true, 1, List.of()), Literals.class));

        same("{\"detail\":\"d\",\"ok\":true}", new Done(true, "d"), Outcome.class);
        same("{\"detail\":\"d\",\"ok\":false}", new Failed(false, "d"), Outcome.class);
        same("{\"scale\":0.5}", new Half(0.5), Scale.class);
        equal(new Double2(2), Json.read("{\"scale\":2}", Scale.class));
        equal(new Half(0.5), Json.read("{\"scale\":5e-1}", Scale.class));
    }

    private static void literalMistakes() {
        fails(INVALID, "not finite", () -> ValueType.of("x", NotFinite.class));
        fails(INVALID, "needs numbers and nothing else", () -> ValueType.of("x", WrongKind.class));
        fails(INVALID, "needs booleans and nothing else", () -> ValueType.of("x", TwoKinds.class));
        fails(INVALID, "each value only once", () -> ValueType.of("x", Twice.class));
        fails(INVALID, "@OneOf is for", () -> ValueType.of("x", NoLiteral.class));
    }

    private static void keys() {
        String message = "must be text or an integer";
        for (String field : List.of("on", "rate")) {
            fails(INVALID, message, () -> Key.field(field).check("x", ValueType.of("x", Literals.class)));
        }
        fails(INVALID, message, () -> Key.self().check("x", ValueType.of("x", Pair.class)));
        // The text "7" and the integer 7 would share a key.
        fails(INVALID, message, () -> Key.self().check("x", ValueType.of("x", Id.class)));
        Key.self().check("x", ValueType.of("x", Only.class));
    }

    private static <T> void same(String text, T value, Class<? super T> type) {
        equal(text, Json.write(value, type));
        equal(value, Json.read(text, type));
    }

    private static String schema(Class<?> type) {
        return Export.json(Schemas.schema(ValueType.of("x", type)));
    }

    private static String model(Class<?> type) {
        return ModelSchema.output(type, ValueType.of("x", type));
    }

    private static String items(String... items) {
        return "{\"tuple\":{\"items\":[" + String.join(",", items) + "]}}";
    }

    private static String union(String... options) {
        return "{\"union\":{\"options\":[" + String.join(",", options) + "]}}";
    }
}
