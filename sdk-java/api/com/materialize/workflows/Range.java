package com.materialize.workflows;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Limits a {@code long} or {@code int}. Both ends are included.
 *
 * {@snippet :
 * public record Order(String id, @Range(min = 1, max = 100) int boxes) {}
 * }
 *
 * <p>The limits are part of the portable schema.
 */
@Retention(RetentionPolicy.RUNTIME)
@Target(ElementType.TYPE_USE)
public @interface Range {
    /**
     * The smallest value. The default is that of the type.
     *
     * @return the minimum
     */
    long min() default Long.MIN_VALUE;

    /**
     * The greatest value. The default is that of the type.
     *
     * @return the maximum
     */
    long max() default Long.MAX_VALUE;
}
