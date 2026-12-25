package com.materialize.workflows;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Gives a record with one component the portable form of that component.
 *
 * {@snippet :
 * @Inline
 * public record Stock(Map<String, List<Long>> units) {}
 *
 * @Inline
 * public record Sku(@Length(min = 1, max = 12) String text) {}
 * }
 *
 * <p>A {@code Stock} is a plain JSON object of lists, and a {@code Sku} is plain text with a limit. This
 * names a type with type arguments or limits where a definition takes a {@code Class}. It works inside
 * other types too.
 *
 * <p>Such a record cannot be the row of a view or an option of a sealed interface, because both need
 * fields. If its value can be null, it cannot be inside an {@code Optional}.
 */
@Documented
@Retention(RetentionPolicy.RUNTIME)
@Target(ElementType.TYPE)
public @interface Inline {}
