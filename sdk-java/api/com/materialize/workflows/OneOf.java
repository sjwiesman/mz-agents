package com.materialize.workflows;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Lists the only values that text or an integer can have. An enum does the same with its constants.
 *
 * <p>A field with one value tells the records of a sealed interface apart.
 *
 * {@snippet :
 * public sealed interface Payment {}
 * public record Card(@OneOf("card") String kind, String number) implements Payment {}
 * public record Voucher(@OneOf("voucher") String kind, String number) implements Payment {}
 * }
 */
@Retention(RetentionPolicy.RUNTIME)
@Target(ElementType.TYPE_USE)
public @interface OneOf {
    /**
     * The values of a {@code String}.
     *
     * @return the text values
     */
    String[] value() default {};

    /**
     * The values of a {@code long} or {@code int}.
     *
     * @return the integer values
     */
    long[] integers() default {};
}
