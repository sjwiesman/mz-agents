/*
 * A host for one recorded job. It replays the frames of the runtime and runs two callbacks in C.
 *
 *   total(order) = price(order.zone) + price(order.zone)
 *   price(zone)  = the price in the row of app.rates
 *
 * fixtures.h has the exact bytes of each message and its decoded text. A real binding generates its
 * messages from host.proto instead.
 */
#include "fixtures.h"
#include "mz_sdk_ffi.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/* The numbers of Rejected.Code, Closed.Code and the two fields of Output in host.proto. */
enum { REJECTED = 7, INVALID_INPUT = 1, INACTIVE_TOKEN = 3 };
enum { CLOSED = 8, CANCELLED = 1, HOST_FAILED = 2, INVALID_ARTIFACT = 3 };

/* out holds the latest output. Each new call frees the one before it. */
typedef struct Host {
  MzSession *session;
  MzBuffer out;
} Host;

static void require(int condition, const char *what) {
  if (!condition) {
    fprintf(stderr, "failed: %s\n", what);
    exit(1);
  }
}

static void expect(const Host *host, const uint8_t *want, size_t len, const char *name) {
  require(host->out.len == len && memcmp(host->out.data, want, len) == 0, name);
}
#define EXPECT(host, want) expect(host, want, sizeof(want), #want)

static void open_session(Host *host, const uint8_t *artifact, size_t len) {
  mz_free(&host->out);
  require(mz_open(artifact, len, &host->session, &host->out) == MZ_OK, "mz_open");
}

static void step(Host *host, const uint8_t *input, size_t len) {
  mz_free(&host->out);
  require(mz_step(host->session, input, len, &host->out) == MZ_OK, "mz_step");
}
#define STEP(host, input) step(host, input, sizeof(input))

static void close_host(Host *host) {
  mz_close(host->session);
  host->session = NULL;
  mz_free(&host->out);
}

/* Send Input{complete{token, result}}. Token and text are short enough for lengths of one byte. */
static void complete(Host *host, uint8_t token, int result) {
  char text[16];
  uint8_t input[32] = {0x22, 0, 0x08, token, 0x12, 0};
  int len = snprintf(text, sizeof text, "%d", result);

  require(len > 0 && (size_t)len < sizeof text && token < 128, "encode Complete");
  input[1] = (uint8_t)(4 + len);
  input[5] = (uint8_t)len;
  memcpy(input + 6, text, (size_t)len);
  step(host, input, 6 + (size_t)len);
}

/*
 * Copy the value out of Output{resume{token, value}}. EXPECT has to match the output first, which
 * proves the layout: two tags and lengths and a small token come before the text.
 */
static void resumed_value(const Host *host, char *text, size_t size) {
  size_t len = host->out.data[5];

  require(len < size && 6 + len == host->out.len, "value of Resume");
  memcpy(text, host->out.data + 6, len);
  text[len] = '\0';
}

static int resumed_int(const Host *host) {
  char text[16];
  int value;

  resumed_value(host, text, sizeof text);
  require(sscanf(text, "%d", &value) == 1, "integer result");
  return value;
}

/* Check the token and code of Rejected, or the code of Closed. The message is free text. */
static void expect_code(const Host *host, uint8_t transfer, uint8_t token, uint8_t code, const char *what) {
  const uint8_t *data = host->out.data;
  uint8_t want[4];
  size_t at = 0, count = 0;

  /* An omitted token is zero, as proto3 requires. */
  if (token != 0) {
    want[count++] = 0x08;
    want[count++] = token;
  }
  want[count++] = transfer == REJECTED ? 0x10 : 0x08;
  want[count++] = code;

  /* Skip frames. Only an output of Closed can have one here, and it is short. */
  while (at + 1 < host->out.len && data[at] == 0x0a) {
    require(transfer == CLOSED && data[at + 1] < 128, what);
    at += 2 + (size_t)data[at + 1];
  }
  require(at < host->out.len && data[at] == ((transfer << 3) | 2), what);
  at++;
  while (at < host->out.len && (data[at] & 0x80) != 0) {
    at++;
  }
  at++;
  require(at + count <= host->out.len && memcmp(data + at, want, count) == 0, what);
}

/* The callbacks. Rust has returned each time that one of these runs, and it never calls them. */

static void price(Host *host) {
  char row[64];
  int rate;

  STEP(host, IN_READ_RATE);
  EXPECT(host, OUT_FETCH_RATE);
  /* A real host sends the frame and waits for the reply here. */
  STEP(host, IN_RATE);
  EXPECT(host, OUT_RESUME_RATE);
  resumed_value(host, row, sizeof row);
  require(sscanf(row, "{\"price\":%d}", &rate) == 1, "row of app.rates");
  printf("price returns %d\n", rate);
  complete(host, 2, rate);
}

static void total(Host *host) {
  int first, second;

  STEP(host, IN_CALL_PRICE);
  EXPECT(host, OUT_LOOKUP_PRICE);
  STEP(host, IN_PRICE_NOT_FOUND);
  EXPECT(host, OUT_RUN_PRICE);
  price(host);
  EXPECT(host, OUT_RESUME_PRICE);
  first = resumed_int(host);

  /* The core remembers the answer, so the same call resumes without a frame or a callback. */
  STEP(host, IN_CALL_PRICE);
  EXPECT(host, OUT_RESUME_PRICE);
  second = resumed_int(host);
  printf("total returns %d\n", first + second);
  complete(host, 1, first + second);
}

static void start_job(Host *host) {
  open_session(host, ARTIFACT, sizeof ARTIFACT);
  require(host->session != NULL, "session");
  EXPECT(host, OUT_HELLO);
  STEP(host, IN_INVOKE);
  EXPECT(host, OUT_RUN_TOTAL);
}

static void run_job(void) {
  static const uint8_t garbage[] = {0xff};
  Host host = {NULL, {NULL, 0}};

  start_job(&host);

  /* A rejected input changes nothing. The job goes on from the same callback. */
  complete(&host, 9, 0);
  expect_code(&host, REJECTED, 9, INACTIVE_TOKEN, "unknown token");
  STEP(&host, garbage);
  expect_code(&host, REJECTED, 0, INVALID_INPUT, "malformed input");

  /* The same holds for a call that fails. Its output is empty and needs no mz_free. */
  mz_free(&host.out);
  require(mz_step(host.session, NULL, 1, &host.out) == MZ_INVALID_ARGUMENT, "null input");
  require(host.out.data == NULL && host.out.len == 0, "empty output on failure");

  total(&host);
  EXPECT(&host, OUT_FINISHED);

  /* An output outlives its session, and mz_free resets it. */
  mz_close(host.session);
  EXPECT(&host, OUT_FINISHED);
  mz_free(&host.out);
  require(host.out.data == NULL && host.out.len == 0, "reset output");
  mz_free(&host.out);
}

static void refuse_artifact(void) {
  static const uint8_t garbage[] = {0xff};
  Host host = {NULL, {NULL, 0}};

  open_session(&host, garbage, sizeof garbage);
  require(host.session == NULL, "no session for an invalid artifact");
  expect_code(&host, CLOSED, 0, INVALID_ARTIFACT, "invalid artifact");
  close_host(&host);
}

/* Abort an open job. Any later step gets the same Closed. */
static void abort_job(const uint8_t *input, size_t len, uint8_t code, const char *what) {
  Host host = {NULL, {NULL, 0}};

  start_job(&host);
  step(&host, input, len);
  expect_code(&host, CLOSED, 0, code, what);
  STEP(&host, IN_CALL_PRICE);
  expect_code(&host, CLOSED, 0, code, what);
  close_host(&host);
}

int main(void) {
  require(mz_abi_version() == MZ_ABI_VERSION, "ABI version");
  run_job();
  refuse_artifact();
  abort_job(IN_HOST_FAILED, sizeof IN_HOST_FAILED, HOST_FAILED, "failed callback");
  abort_job(IN_CANCELLED, sizeof IN_CANCELLED, CANCELLED, "cancelled job");
  puts("ok");
  return 0;
}
