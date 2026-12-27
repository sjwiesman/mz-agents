/*
 * The C ABI of the Rust worker core. The native library and the WebAssembly module export the same
 * functions. sdk-core/proto/host.proto defines the bytes that they exchange.
 *
 * Memory
 *   - The host owns its input. The library reads it only during the call and keeps no pointer to it.
 *   - The library owns each output until the host passes its MzBuffer to mz_free. An output stays
 *     valid across later calls and after mz_close.
 *   - A call overwrites the MzBuffer that it gets without reading it. Free an earlier output first.
 *   - The input, the MzBuffer and the MzSession or MzLink pointer of one call must not overlap.
 *   - Input may be null if its length is zero. Any other pointer must be valid and aligned.
 *
 * Threads
 *   - Calls on one session must never overlap, and that includes mz_close. A session may move between
 *     threads if the host orders the calls. Different sessions are independent. The same holds for links.
 *   - No function calls back into the host or waits for I/O.
 *
 * Failures
 *   - MZ_OK means the output holds a serialized BuildResult, RuleResult, ValueResult, Output or LinkOutput. A
 *     Rejected or Closed transfer is such an output and no failure of the call.
 *   - With any other status the output is {NULL, 0} and needs no mz_free.
 *   - The native library contains panics, and Rust's panic handler reports them on stderr. A panic in
 *     WebAssembly is a trap. Discard the whole instance after a trap.
 *   - Running out of memory or stack ends the process, or traps in WebAssembly.
 */
#ifndef MZ_SDK_FFI_H
#define MZ_SDK_FFI_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#define MZ_ABI_VERSION 2

#define MZ_OK 0
/* A required pointer is null, or the input is longer than any object can be. The session is unchanged. */
#define MZ_INVALID_ARGUMENT 1
/* The core panicked in this call or in an earlier step of the session. Only mz_close is useful now. */
#define MZ_PANICKED 2

typedef struct MzSession MzSession;
typedef struct MzLink MzLink;

typedef struct MzBuffer {
  uint8_t *data;
  size_t len;
} MzBuffer;

/* BuildResult from serialized Application declarations. Free the result even on a validation error. */
int32_t mz_build(const uint8_t *data, size_t len, MzBuffer *out);
/* BuildResult from the higher-level declarations of expansion.proto. */
int32_t mz_expand(const uint8_t *data, size_t len, MzBuffer *out);

/* One portable JSON planning event. See sdk-core/proto/README.md for the envelope. */
int32_t mz_plan(const uint8_t *data, size_t len, MzBuffer *out);

/* RuleResult from a RuleRequest. The runtime still compiles and enforces the resulting rules. */
int32_t mz_rules(const uint8_t *data, size_t len, MzBuffer *out);

/* ValueResult from a ValueRequest, which canonicalizes, validates or identifies one JSON value. */
int32_t mz_value(const uint8_t *data, size_t len, MzBuffer *out);

/* The version of this ABI. Compare it with MZ_ABI_VERSION before any other call. */
uint32_t mz_abi_version(void);

/*
 * Open a session on the bytes of an artifact. An artifact that the core refuses gives MZ_OK, a Closed
 * output and a null session. A failure also sets *session to null, if session itself is not null.
 */
int32_t mz_open(const uint8_t *data, size_t len, MzSession **session, MzBuffer *out);

/* Apply one serialized Input. */
int32_t mz_step(MzSession *session, const uint8_t *data, size_t len, MzBuffer *out);

/* Release an output and reset it to {NULL, 0}. Null and a reset buffer are allowed. */
void mz_free(MzBuffer *out);

/* Release a session in any state. Null is allowed. The handle is invalid afterwards. */
void mz_close(MzSession *session);

/* Open the connection that the workers of a process share. A failure sets *link to null. */
int32_t mz_link_open(MzLink **link);

/* Apply one serialized LinkInput. */
int32_t mz_link_step(MzLink *link, const uint8_t *data, size_t len, MzBuffer *out);

/* Release a link in any state. Null is allowed. The handle is invalid afterwards. */
void mz_link_close(MzLink *link);

#ifdef __wasm32__
/*
 * Allocate linear memory for the arguments of a call, zeroed and aligned to 8 bytes. Returns null on
 * failure. Any call can grow the memory, so create views of it again afterwards.
 */
uint8_t *mz_alloc(size_t len);

/* Release memory from mz_alloc, with the same length. Null is allowed. Never pass an output here. */
void mz_dealloc(uint8_t *ptr, size_t len);
#endif

#ifdef __cplusplus
}
#endif

#endif
