package com.materialize.workflows;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * The value of a record component that a model leaves out.
 *
 * {@snippet :
 * public record Search(
 *         String place,
 *         @DefaultJson("10") int limit,
 *         @DefaultJson("\"price\"") String order,
 *         @DefaultJson("null") Optional<String> airline) {}
 * }
 *
 * <p>The model sees the default in the JSON Schema, and the component is not required there. A component
 * without this annotation is required, even if it is an {@code Optional}.
 *
 * <p>This applies only to what a model writes. Every field of a row or of another portable value has to be
 * present.
 */
@Documented
@Retention(RetentionPolicy.RUNTIME)
@Target(ElementType.RECORD_COMPONENT)
public @interface DefaultJson {
    /**
     * The default as JSON. Text needs its quotes, and a {@code BigDecimal} is text.
     *
     * @return one JSON value that the type of the component accepts
     */
    String value();
}
