package com.materialize.workflows.internal;

import static java.lang.foreign.ValueLayout.ADDRESS;
import static java.lang.foreign.ValueLayout.JAVA_BYTE;
import static java.lang.foreign.ValueLayout.JAVA_INT;
import static java.lang.foreign.ValueLayout.JAVA_LONG;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Parser;
import com.materialize.workflows.internal.host.BuildResult;
import com.materialize.workflows.internal.host.Input;
import com.materialize.workflows.internal.host.Introduce;
import com.materialize.workflows.internal.host.Leave;
import com.materialize.workflows.internal.host.LinkInput;
import com.materialize.workflows.internal.host.LinkOutput;
import com.materialize.workflows.internal.host.Output;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.lang.foreign.Arena;
import java.lang.foreign.FunctionDescriptor;
import java.lang.foreign.Linker;
import java.lang.foreign.MemoryLayout;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.SymbolLookup;
import java.lang.invoke.MethodHandle;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * The core in the shared library, over the C ABI of sdk-core/ffi/include/mz_sdk_ffi.h. All native access
 * of the SDK is in this class.
 *
 * <p>Memory for the arguments lives as long as one call. The library owns each output, so it is copied
 * and released before the call returns.
 */
@SuppressWarnings("restricted") // The library has to be loaded, and an output has a length that only it knows.
public final class NativeCore implements Core {
    /** The system property with the path of the shared library. It takes precedence over a platform jar. */
    public static final String LIBRARY = "com.materialize.workflows.library";

    private static final int ABI_VERSION = 2;

    /** {@code MzBuffer}. A size_t has 64 bits on every platform with a JDK that this SDK supports. */
    private static final MemoryLayout BUFFER = MemoryLayout.structLayout(ADDRESS, JAVA_LONG);

    private static final MethodHandle PLAN;
    private static final MethodHandle BUILD;
    private static final MethodHandle EXPAND;
    private static final MethodHandle VALUE;
    private static final MethodHandle OPEN;
    private static final MethodHandle STEP;
    private static final MethodHandle FREE;
    private static final MethodHandle CLOSE;
    private static final MethodHandle LINK_OPEN;
    private static final MethodHandle LINK_STEP;
    private static final MethodHandle LINK_CLOSE;

    static {
        String path = System.getProperty(LIBRARY);
        var linker = Linker.nativeLinker();
        var library = path == null ? packaged() : SymbolLookup.libraryLookup(Path.of(path), Arena.global());
        int version;
        try {
            version = (int) linker.downcallHandle(library.findOrThrow("mz_abi_version"), FunctionDescriptor.of(JAVA_INT))
                    .invokeExact();
        } catch (Throwable broken) {
            throw unexpected(broken);
        }
        if (version != ABI_VERSION) {
            throw new IllegalStateException((path == null ? "the packaged native core" : path) + " has ABI version "
                    + version + ", not " + ABI_VERSION);
        }
        var registration = FunctionDescriptor.of(JAVA_INT, ADDRESS, JAVA_LONG, ADDRESS);
        PLAN = linker.downcallHandle(library.findOrThrow("mz_plan"), registration);
        BUILD = linker.downcallHandle(library.findOrThrow("mz_build"), registration);
        EXPAND = linker.downcallHandle(library.findOrThrow("mz_expand"), registration);
        VALUE = linker.downcallHandle(library.findOrThrow("mz_value"), registration);
        OPEN = linker.downcallHandle(
                library.findOrThrow("mz_open"), FunctionDescriptor.of(JAVA_INT, ADDRESS, JAVA_LONG, ADDRESS, ADDRESS));
        var step = FunctionDescriptor.of(JAVA_INT, ADDRESS, ADDRESS, JAVA_LONG, ADDRESS);
        STEP = linker.downcallHandle(library.findOrThrow("mz_step"), step);
        FREE = linker.downcallHandle(library.findOrThrow("mz_free"), FunctionDescriptor.ofVoid(ADDRESS));
        CLOSE = linker.downcallHandle(library.findOrThrow("mz_close"), FunctionDescriptor.ofVoid(ADDRESS));
        LINK_OPEN = linker.downcallHandle(library.findOrThrow("mz_link_open"), FunctionDescriptor.of(JAVA_INT, ADDRESS));
        LINK_STEP = linker.downcallHandle(library.findOrThrow("mz_link_step"), step);
        LINK_CLOSE = linker.downcallHandle(library.findOrThrow("mz_link_close"), FunctionDescriptor.ofVoid(ADDRESS));
    }

    /**
     * Loads the library from the platform jar. Its directory is no legal package name, so a named module
     * does not encapsulate it, and one lookup serves the class path and the module path.
     */
    private static SymbolLookup packaged() {
        String platform = platform();
        String file = System.mapLibraryName("mz_sdk_ffi");
        String resource = "META-INF/com.materialize.workflows/" + platform + "/" + file;
        try (var library = NativeCore.class.getClassLoader().getResourceAsStream(resource)) {
            if (library == null) {
                throw new IllegalStateException("no native core for " + platform
                        + ": add the runtime dependency com.materialize:workflows with the classifier " + platform
                        + ", or set the system property " + LIBRARY + " to the path of the library");
            }
            return extracted(library, file);
        } catch (IOException failed) {
            throw new UncheckedIOException("cannot extract the native core to java.io.tmpdir", failed);
        }
    }

    /** The system loader needs a file, but only until it has mapped the library. */
    private static SymbolLookup extracted(InputStream library, String file) throws IOException {
        // Only this user can write to the new directory.
        Path directory = Files.createTempDirectory("mz-workflows-");
        Path copy = directory.resolve(file);
        try {
            Files.copy(library, copy);
            return SymbolLookup.libraryLookup(copy, Arena.global());
        } catch (IllegalArgumentException rejected) {
            throw new IllegalStateException(
                    "cannot load the packaged native core from " + directory
                            + ": java.io.tmpdir has to allow execution, and Linux needs a compatible glibc",
                    rejected);
        } finally {
            Files.deleteIfExists(copy);
            Files.deleteIfExists(directory);
        }
    }

    /** The classifier of the platform jar for this JVM. */
    private static String platform() {
        String system = System.getProperty("os.name") + " " + System.getProperty("os.arch");
        return switch (system) {
            case "Linux amd64" -> "linux-x86_64";
            case "Mac OS X aarch64" -> "macos-aarch64";
            default -> throw new IllegalStateException("there is no packaged native core for " + system
                    + ": set the system property " + LIBRARY + " to the path of the library");
        };
    }

    /** Null after {@link #close} and for a refused artifact. The library then rejects a step. */
    private MemorySegment session;

    private Output opened;

    /**
     * Checks and encodes a serialized {@code mz_workflows_contracts.Application}. This opens no session.
     *
     * @return the artifact and its fingerprint
     * @throws IllegalArgumentException if the core refuses the declarations, with its reason
     */
    public static BuildResult build(byte[] declarations) {
        return register(BUILD, declarations);
    }

    /**
     * Like {@link #build}, for a serialized {@code Expansion} of expansion.proto.
     *
     * @return the artifact and its fingerprint
     * @throws IllegalArgumentException if the core refuses the declarations, with its reason
     */
    public static BuildResult expand(byte[] declarations) {
        return register(EXPAND, declarations);
    }

    /** Advance a portable plan by one event. */
    public static byte[] plan(byte[] request) {
        return transform(PLAN, request);
    }

    /** Answers a serialized {@code ValueRequest} of host.proto with a serialized {@code ValueResult}. */
    public static byte[] value(byte[] request) {
        return transform(VALUE, request);
    }

    private static BuildResult register(MethodHandle function, byte[] declarations) {
        BuildResult result = parse(transform(function, declarations), BuildResult.parser());
        if (!result.getError().isEmpty()) {
            throw new IllegalArgumentException(result.getError());
        }
        return result;
    }

    private static byte[] transform(MethodHandle function, byte[] declarations) {
        try (var arena = Arena.ofConfined()) {
            var out = arena.allocate(BUFFER);
            int status;
            try {
                status = (int) function.invokeExact(
                        arena.allocateFrom(JAVA_BYTE, declarations), (long) declarations.length, out);
            } catch (Throwable broken) {
                throw unexpected(broken);
            }
            return take(status, out);
        }
    }

    /** Opens a session on the bytes of an artifact. */
    public NativeCore(byte[] artifact) {
        try (var arena = Arena.ofConfined()) {
            var handle = arena.allocate(ADDRESS);
            var out = arena.allocate(BUFFER);
            int status;
            try {
                status = (int) OPEN.invokeExact(
                        arena.allocateFrom(JAVA_BYTE, artifact), (long) artifact.length, handle, out);
            } catch (Throwable broken) {
                throw unexpected(broken);
            }
            session = handle.get(ADDRESS, 0);
            try {
                opened = take(status, out, Output.parser());
            } catch (RuntimeException | Error failed) {
                close();
                throw failed;
            }
        }
    }

    @Override
    public Output opened() {
        return opened;
    }

    /** Says in the hello which code this worker runs. An empty text stands for code that nobody can identify. */
    public void introduce(String code) {
        opened = step(Input.newBuilder()
                .setIntroduce(Introduce.newBuilder().setLanguage("java").setCode(code))
                .build());
    }

    /** The message that asks the runtime for no more jobs. Take it before the first job, and send it at any time. */
    public ByteString farewell() {
        return step(Input.newBuilder().setLeave(Leave.getDefaultInstance()).build()).getFrames(0);
    }

    @Override
    public Output step(Input input) {
        return parse(advance(STEP, session, input.toByteArray()), Output.parser());
    }

    /** Advances a session or a link by one serialized input. */
    private static byte[] advance(MethodHandle function, MemorySegment handle, byte[] input) {
        try (var arena = Arena.ofConfined()) {
            var out = arena.allocate(BUFFER);
            int status;
            try {
                status = (int) function.invokeExact(
                        handle, arena.allocateFrom(JAVA_BYTE, input), (long) input.length, out);
            } catch (Throwable broken) {
                throw unexpected(broken);
            }
            return take(status, out);
        }
    }

    /** The connection that the workers of a process share, without its socket. One thread uses it at a time. */
    public static final class Link implements AutoCloseable {
        /** Null after {@link #close}. The library then rejects a step. */
        private MemorySegment link;

        /** Opens a connection without a worker. */
        public Link() {
            try (var arena = Arena.ofConfined()) {
                var handle = arena.allocate(ADDRESS);
                int status;
                try {
                    status = (int) LINK_OPEN.invokeExact(handle);
                } catch (Throwable broken) {
                    throw unexpected(broken);
                }
                if (status != 0) {
                    throw new IllegalStateException("the native core failed with status " + status);
                }
                link = handle.get(ADDRESS, 0);
            }
        }

        /** Applies one input, and returns what there is to do. */
        public LinkOutput step(LinkInput input) {
            return parse(advance(LINK_STEP, link, input.toByteArray()), LinkOutput.parser());
        }

        @Override
        public void close() {
            MemorySegment released = link;
            link = MemorySegment.NULL;
            try {
                LINK_CLOSE.invokeExact(released);
            } catch (Throwable broken) {
                throw unexpected(broken);
            }
        }
    }

    @Override
    public void close() {
        MemorySegment released = session;
        session = MemorySegment.NULL;
        try {
            CLOSE.invokeExact(released);
        } catch (Throwable broken) {
            throw unexpected(broken);
        }
    }

    private static <M> M take(int status, MemorySegment out, Parser<M> parser) {
        return parse(take(status, out), parser);
    }

    private static byte[] take(int status, MemorySegment out) {
        if (status != 0) {
            throw new IllegalStateException("the native core failed with status " + status);
        }
        byte[] bytes;
        try {
            bytes = out.get(ADDRESS, 0)
                    .reinterpret(out.get(JAVA_LONG, ADDRESS.byteSize()))
                    .toArray(JAVA_BYTE);
        } finally {
            try {
                FREE.invokeExact(out);
            } catch (Throwable broken) {
                throw unexpected(broken);
            }
        }
        return bytes;
    }

    private static <M> M parse(byte[] bytes, Parser<M> parser) {
        try {
            return parser.parseFrom(bytes);
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalStateException("the native core returned a malformed output", malformed);
        }
    }

    /** A method handle declares every exception, but a call into the library throws none of its own. */
    private static AssertionError unexpected(Throwable broken) {
        return new AssertionError("a native call failed", broken);
    }
}
