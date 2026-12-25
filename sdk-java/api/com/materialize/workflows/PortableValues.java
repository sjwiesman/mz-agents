package com.materialize.workflows;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import com.materialize.workflows.internal.NativeCore;
import com.materialize.workflows.internal.host.Canonicalize;
import com.materialize.workflows.internal.host.Identify;
import com.materialize.workflows.internal.host.ValueRequest;
import com.materialize.workflows.internal.host.ValueResult;
import java.nio.CharBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import mz_workflows_contracts.SchemaOuterClass.Identity;
import mz_workflows_contracts.SchemaOuterClass.Schema;

/** The canonical text and the key of a JSON value, from the core that every SDK shares. */
final class PortableValues {
    private PortableValues() {}

    /**
     * The canonical text of JSON in any spelling.
     *
     * @throws IllegalArgumentException if the text is not JSON or has no canonical form
     */
    static String canonical(String json) {
        return ask(request(json).setCanonicalize(Canonicalize.getDefaultInstance()));
    }

    /**
     * The key of a target, whose text has to be canonical already.
     *
     * @throws IllegalArgumentException if the target does not match the schema, the identity does not fit
     *     the schema, or a part of the key is empty
     */
    static String identify(String json, Schema schema, Identity identity) {
        return ask(request(json)
                .setIdentify(Identify.newBuilder()
                        .setSchema(schema.toByteString())
                        .setIdentity(identity.toByteString())));
    }

    /** Encodes the text here, because protobuf replaces an unpaired surrogate and so changes the value. */
    private static ValueRequest.Builder request(String json) {
        try {
            var bytes = StandardCharsets.UTF_8.newEncoder().encode(CharBuffer.wrap(json));
            return ValueRequest.newBuilder().setJsonBytes(ByteString.copyFrom(bytes));
        } catch (CharacterCodingException malformed) {
            throw new IllegalArgumentException("expected valid Unicode", malformed);
        }
    }

    private static String ask(ValueRequest.Builder request) {
        ValueResult result;
        try {
            result = ValueResult.parseFrom(NativeCore.value(request.build().toByteArray()));
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalStateException("the native core returned a malformed output", malformed);
        }
        return switch (result.getResultCase()) {
            case VALUE -> result.getValue();
            case ERROR -> throw new IllegalArgumentException(result.getError());
            case RESULT_NOT_SET -> throw new IllegalStateException("the native core returned no value");
        };
    }
}
