package com.materialize.workflows;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * The portable text of an enum constant, if it differs from the Java name.
 *
 * {@snippet :
 * public enum Status {
 *     @WireValue("paid") PAID,
 *     @WireValue("open") OPEN
 * }
 * }
 */
@Retention(RetentionPolicy.RUNTIME)
@Target(ElementType.FIELD)
public @interface WireValue {
    /**
     * The text on the wire.
     *
     * @return the portable text
     */
    String value();
}
