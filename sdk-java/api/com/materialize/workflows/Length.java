package com.materialize.workflows;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Limits the length of text, which counts Unicode code points, or the size of a list, array or map.
 *
 * {@snippet :
 * public record Post(@Length(min = 1, max = 80) String title, @Length(max = 5) List<@Length(max = 20) String> tags) {}
 * }
 *
 * <p>The limits are part of the portable schema.
 */
@Retention(RetentionPolicy.RUNTIME)
@Target(ElementType.TYPE_USE)
public @interface Length {
    /**
     * The smallest length.
     *
     * @return the minimum, which is not negative
     */
    int min() default 0;

    /**
     * The greatest length. The default sets no limit.
     *
     * @return the maximum
     */
    int max() default Integer.MAX_VALUE;
}
