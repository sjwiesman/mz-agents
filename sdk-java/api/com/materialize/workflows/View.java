package com.materialize.workflows;

import java.util.List;
import java.util.Optional;
import java.util.regex.Pattern;
import java.util.stream.Stream;

/**
 * A view in Materialize whose rows start workflows or answer reads.
 *
 * {@snippet :
 * static final View<Order> ORDERS = View.of("app.orders", Order.class, "id");
 * }
 *
 * <p>Rules can use a column marked {@link Live} at the moment the runtime decides.
 *
 * @param <R> the record that a row becomes
 */
public final class View<R> implements ReadSource, RuleSource {
    private static final Pattern RELATION = Pattern.compile("[^.]+\\.[^.]+");

    private final String name;
    private final Class<R> row;
    private final String keyColumn;
    private final ValueType.Struct type;
    private final List<String> liveFields;
    private final Optional<String> readiness;

    private View(String name, Class<R> row, String keyColumn, Optional<String> readiness) {
        this.name = Checks.name("view", name);
        checkRelation(name);
        this.row = row;
        this.keyColumn = Checks.text(toString(), "the key column", keyColumn);
        this.type = ValueType.row(toString(), row);
        this.liveFields = Stream.of(row.getRecordComponents())
                .filter(component -> component.isAnnotationPresent(Live.class))
                .map(ValueType::wireName)
                .sorted(Checks.CODE_POINTS)
                .toList();
        this.readiness = readiness;
    }

    private void checkRelation(String relation) {
        if (!RELATION.matcher(relation).matches()) {
            throw new IllegalArgumentException(this + ": use schema.relation");
        }
    }

    /**
     * Defines a view.
     *
     * @param name the view with its schema, as in {@code app.orders}
     * @param row a public record with the columns to read. Leave out what no function needs, because a
     *     change to a listed column runs the workflow again
     * @param keyColumn the column that identifies a row. It is unique text, and need not be in the record
     * @param <R> the type of a row
     * @return the definition
     */
    public static <R> View<R> of(String name, Class<R> row, String keyColumn) {
        return new View<>(name, row, keyColumn, Optional.empty());
    }

    /**
     * Defines this view again with a relation that says whether its data is complete. Use it if missing rows
     * could mean a backfill. The result is another definition, so call this where the constant is set.
     *
     * {@snippet :
     * static final View<Hall> HALLS = View.of("app.halls", Hall.class, "hall").readyWhen("app.halls_ready");
     * }
     *
     * @param relation a relation with its schema. It has a single row, whose column {@code ready} says
     *     whether the data is complete
     * @return the new definition
     */
    public View<R> readyWhen(String relation) {
        checkRelation(Checks.text(toString(), "the readiness relation", relation));
        return new View<>(name, row, keyColumn, Optional.of(relation));
    }

    /**
     * The value of a column at the moment the runtime decides, for a rule. It can differ from what the
     * function read. While the row is missing, the request waits.
     *
     * {@snippet :
     * Rule.waitFor(RATES.live("EUR", "cents").atMost(120))
     * }
     *
     * @param key the key of the row
     * @param field the portable name of a {@link Live} field
     * @return the live amount
     */
    public Amount live(String key, String field) {
        if (!liveFields.contains(field)) {
            throw new IllegalArgumentException(this + ": mark " + field + " with @Live in " + row.getSimpleName());
        }
        return Amount.of(Amount.Kind.LIVE, this, key, field);
    }

    @Override
    public String name() {
        return name;
    }

    Class<R> row() {
        return row;
    }

    String keyColumn() {
        return keyColumn;
    }

    ValueType.Struct type() {
        return type;
    }

    /** The portable names of the columns that rules can use, sorted. */
    List<String> liveFields() {
        return liveFields;
    }

    Optional<String> readiness() {
        return readiness;
    }

    @Override
    public String toString() {
        return "view " + name;
    }
}
