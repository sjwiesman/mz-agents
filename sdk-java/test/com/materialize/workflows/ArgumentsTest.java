package com.materialize.workflows;

import static com.materialize.workflows.Tests.equal;
import static com.materialize.workflows.Tests.fails;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Argument lists and inline records. The portable form is that of a Python tuple of the same types. Python
 * refers to every record by name, and the core writes out those that are not recursive.
 */
public final class ArgumentsTest {
    private static final Class<IllegalArgumentException> INVALID = IllegalArgumentException.class;
    private static final String TEXT = "{\"text\":{}}";
    private static final String INTEGER = "{\"integer\":{}}";
    private static final String NULL = "{\"scalar\":\"NULL\"}";
    private static final String TREE = "\"definitions\":[{\"name\":\"Tree\",\"type\":"
            + record("children", list("{\"ref\":\"Tree\"}"), "name", TEXT) + "}]}";

    public record Line(@Range(min = 1) long units, String sku) {}

    public record Tree(String name, List<Tree> children) {}

    @Arguments
    public record None() {}

    /** The names are in reverse order, so sorting them would show. */
    @Arguments
    public record Many(
            String z,
            @Range(min = 1, max = 9) long y,
            Line x,
            Optional<Line> w,
            List<Tree> v,
            Tree u,
            BigDecimal t) {}

    @Arguments
    public record Picky(long units) {
        public Picky {
            if (units < 0) {
                throw new IllegalArgumentException("negative");
            }
        }
    }

    @Inline
    public record Stock(Map<String, List<Long>> units) {}

    @Inline
    public record Sku(@Length(min = 1, max = 12) String text) {}

    @Inline
    public record Note(Optional<String> text) {}

    @Inline
    public record Anything(Object value) {}

    /** Inline types inside an inline type. */
    @Inline
    public record Skus(List<Sku> all) {}

    @Inline
    public record OneLine(Line line) {}

    @Inline
    public record Nest(List<Nest> inner) {}

    @Inline
    public record Even(long value) {
        public Even {
            if (value % 2 != 0) {
                throw new IllegalArgumentException("odd");
            }
        }
    }

    public record Shelf(Stock stock, Sku sku, Optional<Sku> backup, Note note, OneLine line, Skus[] groups) {}

    @Arguments
    public record Mixed(Stock stock, Sku sku, Note note) {}

    public sealed interface Choice permits Named, Counted {}

    public record Named(Sku id) implements Choice {}

    public record Counted(Even id, long count) implements Choice {}

    public record Nested(None none) {}

    public record NestedList(List<Optional<None>> none) {}

    @Arguments
    public record Itself(Optional<Itself> next) {}

    @Arguments
    public record Renamed(@WireName("other") long units) {}

    @Arguments
    @Inline
    public record Both(long units) {}

    @Inline
    public record Two(long one, long other) {}

    @Inline
    public record InlineRenamed(@WireName("other") long units) {}

    @Inline
    public enum Constant {
        ONE
    }

    public record MaybeNote(Optional<Note> note) {}

    public record MaybeAnything(Optional<Anything> value) {}

    public sealed interface InlineChoice permits InlineOption, PlainOption {}

    @Inline
    public record InlineOption(long units) implements InlineChoice {}

    public record PlainOption(long count) implements InlineChoice {}

    public sealed interface Same permits Left, Right {}

    public record Left(Sku id) implements Same {}

    public record Right(String id) implements Same {}

    /** The field has the same name in each record, and only the kind of its inline value differs. */
    public sealed interface ByKind permits TextId, MapId, ListId {}

    public record TextId(Sku id) implements ByKind {}

    public record MapId(Stock id) implements ByKind {}

    public record ListId(Skus id) implements ByKind {}

    public sealed interface SameKind permits SkuList, NestList {}

    public record SkuList(Skus id) implements SameKind {}

    public record NestList(Nest id) implements SameKind {}

    /** Stands for a recursive type that refers back to it. */
    @Inline
    public record Root(Branch branch) {}

    public record Branch(List<Root> roots, List<Branch> branches) {}

    @Inline
    public record Endless(Endless next) {}

    @Inline
    public record Here(There there) {}

    @Inline
    public record There(Here here) {}

    @Inline
    public record Through(Around around) {}

    public record Around(Through through) {}

    @Inline
    public record Maybe(Optional<Maybe> next) {}

    @Inline
    public record Empty() {}

    @Inline
    public sealed interface InlineInterface permits Implementation {}

    public record Implementation(long value) implements InlineInterface {}

    @Arguments
    public enum ArgumentsConstant {
        ONE
    }

    private ArgumentsTest() {}

    static void register(Tests tests) {
        tests.test("an argument list has its components by position", ArgumentsTest::arguments);
        tests.test("the schema of an argument list is a tuple in the order of the source", ArgumentsTest::tuples);
        tests.test("an argument list is not a value", ArgumentsTest::misplaced);
        tests.test("an inline record has the text of its component", ArgumentsTest::inline);
        tests.test("an inline record has the schema of its component", ArgumentsTest::inlineSchemas);
        tests.test("an inline record that would be ambiguous is rejected", ArgumentsTest::inlineMistakes);
        tests.test("the kind of an inline field tells records apart", ArgumentsTest::inlineKinds);
        tests.test("an inline record can be recursive if its values end", ArgumentsTest::inlineRecursion);
        tests.test("a malformed form is rejected", ArgumentsTest::malformed);
    }

    private static void arguments() {
        passes("[]", new None(), None.class);
        var tree = new Tree("a", List.of(new Tree("b", List.of())));
        String text = "{\"children\":[{\"children\":[],\"name\":\"b\"}],\"name\":\"a\"}";
        passes(
                "[\"z\",2,{\"sku\":\"s\",\"units\":3},null,[" + text + "]," + text + ",\"1.50\"]",
                new Many("z", 2, new Line(3, "s"), Optional.empty(), List.of(tree), tree, new BigDecimal("1.50")),
                Many.class);
        passes(
                "[{\"a\":[],\"b\":[2]},\"k\",null]",
                new Mixed(new Stock(Map.of("b", List.of(2L), "a", List.of())), new Sku("k"), new Note(Optional.empty())),
                Mixed.class);
        // Without the annotation a record is one argument.
        passes("[{\"sku\":\"s\",\"units\":3}]", new Line(3, "s"), Line.class);
        passes("[{\"a\":[1]}]", new Stock(Map.of("a", List.of(1L))), Stock.class);

        equal(new Picky(4), Json.readArguments(" [ 4 ] ", Picky.class));
        for (String wrong : new String[] {"[]", "[1,2]", "[null]", "{\"units\":1}", "1", "[1] 2", "[1"}) {
            fails(INVALID, "", () -> Json.readArguments(wrong, Picky.class));
        }
        fails(INVALID, "", () -> Json.readArguments("[1]", None.class));
        fails(INVALID, "rejects its fields", () -> Json.readArguments("[-1]", Picky.class));
        fails(INVALID, "null is not", () -> Json.writeArguments(null, None.class));
        fails(INVALID, "from 1 to 9", () -> Json.writeArguments(
                new Many("z", 10, new Line(3, "s"), Optional.empty(), List.of(), tree, BigDecimal.ONE), Many.class));
    }

    private static void tuples() {
        equal("{\"root\":{\"tuple\":{}}}", tuple(None.class));
        String line = record("sku", TEXT, "units", "{\"integer\":{\"minimum\":1}}");
        equal(
                "{\"root\":" + items(
                        TEXT,
                        "{\"integer\":{\"minimum\":1,\"maximum\":9}}",
                        line,
                        union(line, NULL),
                        list("{\"ref\":\"Tree\"}"),
                        "{\"ref\":\"Tree\"}",
                        "{\"scalar\":\"DECIMAL\"}") + "," + TREE,
                tuple(Many.class));
        equal("{\"root\":" + items(line) + "}", tuple(Line.class));
    }

    private static void misplaced() {
        String message = "@Arguments";
        fails(INVALID, message, () -> ValueType.of("x", Nested.class));
        fails(INVALID, message, () -> ValueType.of("x", NestedList.class));
        fails(INVALID, message, () -> ValueType.of("x", None[].class));
        fails(INVALID, message, () -> ValueType.of("x", Itself.class));
        fails(INVALID, "@WireName", () -> ValueType.of("x", Renamed.class));
        fails(INVALID, message, () -> ValueType.of("x", Both.class));
        fails(INVALID, message, () -> ValueType.row("x", Picky.class));

        var type = ValueType.of("x", Picky.class);
        fails(INVALID, message, () -> Schemas.schema(type));
        fails(INVALID, message, () -> Schemas.type(type));
        fails(INVALID, message, () -> ModelSchema.output(Picky.class, type));
        fails(INVALID, message, () -> Json.write(new Picky(1), Picky.class));
        fails(INVALID, message, () -> Json.write(new Picky(1), Object.class));
        fails(INVALID, message, () -> Json.read("{\"units\":1}", Picky.class));
    }

    private static void inline() {
        same("{\"a\":[1,2]}", new Stock(Map.of("a", List.of(1L, 2L))), Stock.class);
        same("\"k\"", new Sku("k"), Sku.class);
        same("null", new Note(Optional.empty()), Note.class);
        same("\"n\"", new Note(Optional.of("n")), Note.class);
        same("{\"a\":[null]}", new Anything(Map.of("a", Arrays.asList((Object) null))), Anything.class);
        same("null", new Anything(null), Anything.class);
        same("[\"a\",\"b\"]", new Skus(List.of(new Sku("a"), new Sku("b"))), Skus.class);
        same("[[],[[]]]", new Nest(List.of(new Nest(List.of()), new Nest(List.of(new Nest(List.of()))))), Nest.class);
        equal("{\"sku\":\"k\"}", Json.write(Map.of("sku", new Sku("k")), Object.class));

        var shelf = new Shelf(
                new Stock(Map.of()),
                new Sku("k"),
                Optional.of(new Sku("b")),
                new Note(Optional.empty()),
                new OneLine(new Line(1, "s")),
                new Skus[] {new Skus(List.of(new Sku("g")))});
        String text = "{\"backup\":\"b\",\"groups\":[[\"g\"]],\"line\":{\"sku\":\"s\",\"units\":1},"
                + "\"note\":null,\"sku\":\"k\",\"stock\":{}}";
        equal(text, Json.write(shelf, Shelf.class));
        // An array has no equality of its own, so this compares the text.
        equal(text, Json.write(Json.read(text, Shelf.class), Shelf.class));

        same("{\"id\":\"k\"}", new Named(new Sku("k")), Choice.class);
        same("{\"count\":1,\"id\":2}", new Counted(new Even(2), 1), Choice.class);
        same("7", new InlineOption(7), InlineChoice.class);
        same("{\"count\":7}", new PlainOption(7), InlineChoice.class);

        fails(INVALID, "text of 1 to 12 characters", () -> Json.read("\"\"", Sku.class));
        fails(INVALID, "text of 1 to 12 characters", () -> Json.write(new Sku(""), Sku.class));
        fails(INVALID, "rejects its fields", () -> Json.read("3", Even.class));
        fails(INVALID, "", () -> Json.read("{\"text\":\"k\"}", Sku.class));
        fails(INVALID, "null is not", () -> Json.write(null, Sku.class));
        fails(INVALID, "null is not", () -> Json.write(null, Anything.class));
    }

    private static void inlineSchemas() {
        String stock = "{\"map\":{\"key\":" + TEXT + ",\"value\":" + list(INTEGER) + "}}";
        String sku = "{\"text\":{\"min_length\":1,\"max_length\":12}}";
        String note = union(TEXT, NULL);
        equal("{\"root\":" + stock + "}", schema(Stock.class));
        equal("{\"root\":" + sku + "}", schema(Sku.class));
        equal("{\"root\":" + note + "}", schema(Note.class));
        equal("{\"root\":" + list(sku) + "}", schema(Skus.class));
        equal(
                "{\"root\":" + record(
                        "backup", union(sku, NULL),
                        "groups", list(list(sku)),
                        "line", record("sku", TEXT, "units", "{\"integer\":{\"minimum\":1}}"),
                        "note", note,
                        "sku", sku,
                        "stock", stock) + "}",
                schema(Shelf.class));
        equal("{\"root\":" + items(stock, sku, note) + "}", tuple(Mixed.class));
        equal(
                "{\"root\":{\"ref\":\"Nest\"},\"definitions\":[{\"name\":\"Nest\",\"type\":"
                        + list("{\"ref\":\"Nest\"}") + "}]}",
                schema(Nest.class));
        equal(
                "{\"maxLength\":12,\"minLength\":1,\"type\":\"string\"}",
                ModelSchema.output(Sku.class, ValueType.of("x", Sku.class)));
        Key.self().check("x", ValueType.of("x", Sku.class));
    }

    private static void inlineMistakes() {
        fails(INVALID, "one component", () -> ValueType.of("x", Two.class));
        fails(INVALID, "@WireName", () -> ValueType.of("x", InlineRenamed.class));
        fails(INVALID, "are for records", () -> ValueType.of("x", Constant.class));
        fails(INVALID, "cannot be null too", () -> ValueType.of("x", MaybeNote.class));
        fails(INVALID, "cannot be null too", () -> ValueType.of("x", MaybeAnything.class));
        fails(INVALID, "a row is", () -> ValueType.row("x", OneLine.class));
        fails(INVALID, "JSON cannot tell", () -> ValueType.of("x", Same.class));
    }

    private static void inlineKinds() {
        same("{\"id\":\"k\"}", new TextId(new Sku("k")), ByKind.class);
        same("{\"id\":{\"a\":[1]}}", new MapId(new Stock(Map.of("a", List.of(1L)))), ByKind.class);
        same("{\"id\":[\"k\"]}", new ListId(new Skus(List.of(new Sku("k")))), ByKind.class);
        // Nothing below the kind of a field matters, so two lists stay ambiguous.
        fails(INVALID, "JSON cannot tell", () -> ValueType.of("x", SameKind.class));
    }

    private static void inlineRecursion() {
        var leaf = new Branch(List.of(), List.of());
        same(
                "{\"branches\":[{\"branches\":[],\"roots\":[]}],\"roots\":[{\"branches\":[],\"roots\":[]}]}",
                new Root(new Branch(List.of(new Root(leaf)), List.of(leaf))),
                Root.class);
        // The type has only the name of the record that it stands for.
        String branches = list("{\"ref\":\"Branch\"}");
        equal(
                "{\"root\":{\"ref\":\"Branch\"},\"definitions\":[{\"name\":\"Branch\",\"type\":"
                        + record("branches", branches, "roots", branches) + "}]}",
                schema(Root.class));

        fails(INVALID, "Endless contains itself", () -> ValueType.of("x", Endless.class));
        fails(INVALID, "Here contains itself", () -> ValueType.of("x", Here.class));
        fails(INVALID, "Around contains itself", () -> ValueType.of("x", Through.class));
        fails(INVALID, "cannot be null too", () -> ValueType.of("x", Maybe.class));
    }

    private static void malformed() {
        fails(INVALID, "one component", () -> ValueType.of("x", Empty.class));
        fails(INVALID, "are for records", () -> ValueType.of("x", InlineInterface.class));
        fails(INVALID, "are for records", () -> ValueType.of("x", ArgumentsConstant.class));
    }

    private static <T> void same(String text, T value, Class<? super T> type) {
        equal(text, Json.write(value, type));
        equal(value, Json.read(text, type));
    }

    private static <T> void passes(String text, T input, Class<T> type) {
        equal(text, Json.writeArguments(input, type));
        equal(input, Json.readArguments(text, type));
    }

    private static String schema(Class<?> type) {
        return Export.json(Schemas.schema(ValueType.of("x", type)));
    }

    private static String tuple(Class<?> type) {
        return Export.json(Schemas.arguments(ValueType.of("x", type)));
    }

    private static String items(String... items) {
        return "{\"tuple\":{\"items\":[" + String.join(",", items) + "]}}";
    }

    private static String list(String item) {
        return "{\"list\":{\"item\":" + item + "}}";
    }

    private static String union(String... options) {
        return "{\"union\":{\"options\":[" + String.join(",", options) + "]}}";
    }

    private static String record(String... fields) {
        var out = new ArrayList<String>();
        for (int i = 0; i < fields.length; i += 2) {
            out.add("{\"name\":\"" + fields[i] + "\",\"type\":" + fields[i + 1] + "}");
        }
        return "{\"record\":{\"fields\":[" + String.join(",", out) + "]}}";
    }
}
