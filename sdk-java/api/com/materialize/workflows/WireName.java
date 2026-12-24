package com.materialize.workflows;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * The portable name of a record component, if it differs from the Java name.
 *
 * {@snippet :
 * public record Rate(@WireName("unit_price") long unitPrice) {}
 * }
 *
 * <p>For the row of a view this is the name of the column. A {@link Key} uses it too.
 */
@Retention(RetentionPolicy.RUNTIME)
@Target(ElementType.RECORD_COMPONENT)
public @interface WireName {
    /**
     * The name on the wire.
     *
     * @return the portable name
     */
    String value();
}
