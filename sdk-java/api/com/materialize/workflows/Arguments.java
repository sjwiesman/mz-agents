package com.materialize.workflows;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Makes each component of a record one argument of a compute or observable.
 *
 * {@snippet :
 * @Arguments
 * public record Route(String origin, String destination, @Range(min = 1) long boxes) {}
 *
 * static final Compute<Route, Long> QUOTE = Compute.builder("quote", Route.class, Long.class).build();
 * }
 *
 * <p>The same function in Python is {@code quote(ctx, origin, destination, boxes)}. The order of the
 * components is the order of the arguments, so changing it changes the function. The names stay in Java,
 * so a component cannot have a {@link WireName}. A record without components stands for no arguments.
 *
 * <p>Without this annotation the input is one argument, even if it is a record. An argument list is not a
 * value: it cannot be a row, target, receipt or result, or be inside another type.
 */
@Documented
@Retention(RetentionPolicy.RUNTIME)
@Target(ElementType.TYPE)
public @interface Arguments {}
