package com.materialize.workflows;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Adds keywords to the JSON Schema that a model reads for a record component, or replaces them.
 *
 * {@snippet :
 * public record Quote(
 *         @SchemaJson("""
 *                 {"pattern": "^[A-Z]{3}$", "examples": ["EUR"]}""") String currency,
 *         @SchemaJson("""
 *                 {"minimum": 0, "multipleOf": 0.01}""") BigDecimal price) {
 *     public Quote {
 *         if (!currency.matches("[A-Z]{3}")) {
 *             throw new IllegalArgumentException("a currency has three capital letters");
 *         }
 *         if (price.signum() < 0 || price.stripTrailingZeros().scale() > 2) {
 *             throw new IllegalArgumentException("a price is not negative and has at most two decimal places");
 *         }
 *     }
 * }
 * }
 *
 * <p><strong>This only describes a value to the model.</strong> The SDK does not check these keywords, and a
 * model can ignore them. Check the same rules in the constructor of the record, as above. The checks of the
 * portable type always apply, including {@link Length}, {@link Range} and {@link OneOf}, even if a keyword
 * here replaces what the model reads about them.
 *
 * <p>The keywords are part of the schema of tool arguments and of the answer of an {@link Agent}. Each one
 * replaces the whole keyword of the same name, including one from {@link Description} or {@link Title}. The
 * portable type does not change.
 *
 * <p>The keywords stand beside the type of the component. A {@code BigDecimal} can be a number or text in
 * the schema, and JSON Schema applies {@code minimum} and {@code multipleOf} only to the number and
 * {@code pattern} only to the text. To describe the elements of a list, annotate the component of an
 * {@link Inline} record and use that record as the element:
 *
 * {@snippet :
 * @Inline
 * public record Sku(@SchemaJson("""
 *         {"pattern": "^[A-Z]+$"}""") String text) {}
 *
 * public record Order(List<Sku> skus) {}
 * }
 */
@Documented
@Retention(RetentionPolicy.RUNTIME)
@Target(ElementType.RECORD_COMPONENT)
public @interface SchemaJson {
    /**
     * The keywords as a JSON object. {@link DefaultJson} sets {@code default}, and the SDK writes {@code $ref}
     * and {@code $defs}, so none of them can be here. Declaring a tool or an agent fails if this is not a JSON
     * object, or if {@code anyOf} is not a list of objects. The values of other keywords are not checked.
     *
     * @return one JSON object
     */
    String value();
}
