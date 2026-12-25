package com.materialize.workflows;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.RecordComponent;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * Compares the keys of a {@link Page} before and after the row becomes a Java object. Results go to records
 * by position, so a constructor that sorts, drops or renames records would give a result to the wrong one.
 *
 * <p>Only the host sees the object, so only it can check this. The core checks everything else about a page.
 * The constructors can change any other field.
 */
final class PageKeys {
    private static final JsonFactory FACTORY = new JsonFactory();

    private PageKeys() {}

    /**
     * Checks a row that has just been read from this JSON.
     *
     * @throws IllegalArgumentException if the records of the page have other keys or another order
     */
    static void check(Page page, String json, Object row) {
        if (!supplied(page, json).equals(decoded(page, row))) {
            // The keys can be private, so the message leaves them out.
            throw new IllegalArgumentException(row.getClass().getTypeName() + " changes the keys or the order of "
                    + page.items() + ". A page needs the records as they are in the view");
        }
    }

    /** The keys in the JSON, which can have any spelling and columns that the records leave out. */
    private static List<String> supplied(Page page, String json) {
        var keys = new ArrayList<String>();
        try (JsonParser in = FACTORY.createParser(json)) {
            in.nextToken();
            if (enter(in, page.items())) {
                while (in.nextToken() == JsonToken.START_OBJECT) {
                    String key = null;
                    while (in.nextToken() == JsonToken.FIELD_NAME) {
                        boolean found = in.currentName().equals(page.key());
                        in.nextToken();
                        if (found) {
                            key = Json.quote(in.getText());
                        } else {
                            in.skipChildren();
                        }
                    }
                    keys.add(key);
                }
            }
        } catch (IOException malformed) {
            throw new IllegalArgumentException("invalid JSON for a page", malformed);
        }
        return keys;
    }

    /** Moves from the start of an object to the value of a field, and says whether there is one. */
    private static boolean enter(JsonParser in, String field) throws IOException {
        while (in.nextToken() == JsonToken.FIELD_NAME) {
            boolean found = in.currentName().equals(field);
            in.nextToken();
            if (found) {
                return true;
            }
            in.skipChildren();
        }
        return false;
    }

    /** The keys that the handler would see, or null if a constructor has removed the list. */
    private static List<String> decoded(Page page, Object row) {
        List<?> records = switch (plain(component(row, page.items()))) {
            case List<?> list -> list;
            case Object[] array -> Arrays.asList(array);
            case null, default -> null;
        };
        if (records == null) {
            return null;
        }
        var keys = new ArrayList<String>();
        for (Object record : records) {
            // JSON null differs from every key, because a key is quoted.
            keys.add(record == null ? "null" : Json.write(component(record, page.key()), Object.class));
        }
        return keys;
    }

    /** The value inside any {@link Inline} records. */
    private static Object plain(Object value) {
        Object plain = value;
        while (plain != null && RecordForms.isInline(plain.getClass())) {
            plain = get(plain, plain.getClass().getRecordComponents()[0]);
        }
        return plain;
    }

    /** The component with this portable name. */
    private static Object component(Object record, String name) {
        for (RecordComponent component : record.getClass().getRecordComponents()) {
            if (ValueType.wireName(component).equals(name)) {
                return get(record, component);
            }
        }
        throw new IllegalArgumentException(record.getClass().getTypeName() + " has no field " + name);
    }

    private static Object get(Object record, RecordComponent component) {
        try {
            return component.getAccessor().invoke(record);
        } catch (InvocationTargetException failed) {
            throw new IllegalArgumentException(component.getAccessor() + " failed", failed.getCause());
        } catch (IllegalAccessException inaccessible) {
            throw new IllegalStateException(inaccessible);
        }
    }
}
