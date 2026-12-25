package com.materialize.workflows;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Writes a record as a JSON array of its components instead of an object.
 *
 * {@snippet :
 * @Tuple
 * public record Point(double x, double y) {}
 *
 * public record Leg(Point from, Point to) {}
 * }
 *
 * <p>A {@code Point} is {@code [1.5,2.0]}, like a {@code tuple[float, float]} in Python. The array has
 * exactly one element for each component, in their order, so changing the order changes the type. The names
 * stay in Java, so a component cannot have a {@link WireName}.
 *
 * <p>A tuple is one value and works inside other types. As the input of a compute it is one argument, while
 * {@link Arguments} makes each component an argument. A tuple has no fields, so it cannot be the row of a
 * view.
 */
@Documented
@Retention(RetentionPolicy.RUNTIME)
@Target(ElementType.TYPE)
public @interface Tuple {}
