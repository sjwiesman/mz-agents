package com.materialize.workflows;

/**
 * Lets one {@link Decision} settle a list of records together.
 *
 * {@snippet :
 * public record OrderPage(String page, List<Order> orders) {}
 *
 * static final Decision<OrderPage, Boolean[]> SCREEN = Decision.builder("screen", PAGES, Boolean[].class)
 *         .page(new Page("orders", "id", 32))
 *         .build();
 * }
 *
 * <p>The result is an array with one value for each record, in the same order. All of them become final
 * together, or none does. Each is then stored under the key of its record. Leave records that are already
 * decided out of the view.
 *
 * @param items the portable name of the list in the row
 * @param key the portable name of the text field that identifies a record
 * @param limit the most records in a list, at least one
 */
public record Page(String items, String key, int limit) {
    /** Checks that the names are nonempty and that the limit is positive. */
    public Page {
        Checks.text("page", "the items field", items);
        Checks.text("page", "the key field", key);
        if (limit < 1) {
            throw new IllegalArgumentException("page: the limit is at least 1, not " + limit);
        }
    }
}
