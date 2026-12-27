package com.materialize.workflows;

import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Collection;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/**
 * Tells two versions of the code apart that claim to be the same build.
 *
 * <p>The runtime trusts that workers of one build compute the same answers. Somebody who changes a handler and
 * forgets to change the build breaks that. So each worker says which code it has, and the runtime refuses one
 * that differs from the first.
 */
final class CodeDigest {
    private static final String SDK = CodeDigest.class.getPackageName();

    private final Set<Object> seen = new HashSet<>();
    private final Map<String, Class<?>> classes = new TreeMap<>();

    private CodeDigest() {}

    /**
     * A hash of every class that defines a handler, with the classes nested in it. It is empty if the bytes of
     * one are not available. A handler can call other classes, and those are not part of this. It is a
     * safeguard against a common mistake and not proof that two workers are the same.
     */
    static String of(Callbacks callbacks) {
        var digest = new CodeDigest();
        digest.visit(callbacks);
        try {
            var hash = MessageDigest.getInstance("SHA-256");
            for (var entry : digest.classes.entrySet()) {
                String name = entry.getKey();
                try (InputStream bytes =
                        entry.getValue().getResourceAsStream(name.substring(name.lastIndexOf('.') + 1) + ".class")) {
                    if (bytes == null) {
                        return "";
                    }
                    hash.update(bytes.readAllBytes());
                }
            }
            return digest.classes.isEmpty() ? "" : HexFormat.of().formatHex(hash.digest(), 0, 16);
        } catch (IOException unreadable) {
            return "";
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException(impossible);
        }
    }

    /** Follows what this package has wrapped around a handler, and stops at the handler. */
    private void visit(Object value) {
        switch (value) {
            case null -> {}
            case Map<?, ?> map -> map.values().forEach(this::visit);
            case Collection<?> items -> items.forEach(this::visit);
            default -> {
                // The class that declares a lambda is the host of the class of the lambda.
                Class<?> host = value.getClass().getNestHost();
                if (host.getPackageName().startsWith(SDK)) {
                    fields(value);
                } else if (!host.getPackageName().startsWith("java.")) {
                    for (Class<?> member : host.getNestMembers()) {
                        classes.put(member.getName(), member);
                    }
                }
            }
        }
    }

    private void fields(Object value) {
        // Definitions have no code, and an enum or a record of values has nothing to follow either.
        if (value instanceof Definition || !(value instanceof Callbacks || isCode(value)) || !seen.add(value)) {
            return;
        }
        for (Field field : value.getClass().getDeclaredFields()) {
            if (!Modifier.isStatic(field.getModifiers()) && !field.getType().isPrimitive()) {
                field.setAccessible(true);
                try {
                    visit(field.get(value));
                } catch (IllegalAccessException impossible) {
                    throw new IllegalStateException(impossible);
                }
            }
        }
    }

    /** Whether it wraps a handler. That is one of the records of callbacks, or a lambda. */
    private static boolean isCode(Object value) {
        return value.getClass().getNestHost() == Callbacks.class || value.getClass().isHidden();
    }
}
