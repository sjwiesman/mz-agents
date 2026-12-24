package com.materialize.workflows;

import java.util.regex.Pattern;

/**
 * A view in Materialize whose rows start workflows or answer reads.
 *
 * {@snippet :
 * static final View<Order> ORDERS = View.of("app.orders", Order.class, "id");
 * }
 *
 * @param <R> the record that a row becomes
 */
public final class View<R> implements Definition {
    private static final Pattern RELATION = Pattern.compile("[^.]+\\.[^.]+");

    private final String name;
    private final Class<R> row;
    private final String keyColumn;
    private final ValueType.Struct type;

    private View(String name, Class<R> row, String keyColumn) {
        this.name = Checks.name("view", name);
        if (!RELATION.matcher(name).matches()) {
            throw new IllegalArgumentException(this + ": use schema.relation");
        }
        this.row = row;
        this.keyColumn = Checks.text(toString(), "the key column", keyColumn);
        this.type = ValueType.row(toString(), row);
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
        return new View<>(name, row, keyColumn);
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

    @Override
    public String toString() {
        return "view " + name;
    }
}
