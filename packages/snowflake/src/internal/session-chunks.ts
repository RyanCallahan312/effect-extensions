import {
  Channel,
  Context,
  Duration,
  Effect,
  Option,
  Predicate,
  Schedule,
  Schema,
  Sink,
  Stream,
} from "effect";
import { constUndefined } from "effect/Function";
import { FetchHttpClient, HttpClient } from "effect/http";

import { maxArrowBytes } from "./arrow.ts";
import { readRetryAfter } from "./retry-after.ts";
import { SessionError } from "./session-error.ts";
import { traceResultStage } from "./tracing.ts";

export interface SessionChunk {
  readonly budget?: ChunkBytes | undefined;
  readonly rowCount: number;
  readonly compressedSize?: number | undefined;
  readonly uncompressedSize?: number | undefined;
  /** A fresh, bounded GET returning decompressed storage bytes on each run. */
  readonly download: Effect.Effect<Uint8Array, SessionError>;
}

export type SessionArrowChunk = SessionChunk;

export const RowCount = Schema.Int.check(Schema.isGreaterThanOrEqualTo(0));
const ChunkSize = RowCount.check(Schema.isLessThanOrEqualTo(maxArrowBytes));

export const ChunkDescriptor = Schema.Struct({
  compressedSize: Schema.optionalKey(ChunkSize),
  rowCount: RowCount,
  uncompressedSize: Schema.optionalKey(ChunkSize),
  url: Schema.String,
});

export const StorageHeaders = Schema.Record(Schema.String, Schema.String);

const SseAlgorithm = "x-amz-server-side-encryption-customer-algorithm";
const SseKey = "x-amz-server-side-encryption-customer-key";

const allowedHeaders = new Set([
  SseAlgorithm,
  SseKey,
  "x-amz-server-side-encryption-customer-key-md5",
  "x-goog-encryption-algorithm",
  "x-goog-encryption-key",
  "x-goog-encryption-key-sha256",
  "x-ms-encryption-algorithm",
  "x-ms-encryption-key",
  "x-ms-encryption-key-sha256",
  "x-ms-version",
]);

// Storage URLs are minted by the authenticated Snowflake response. Restrict
// scheme and authority, and accept plain HTTP only for the configured emulator.
const parseUrl = Option.liftThrowable((url: string) => new URL(url));
const dnsName = /^(?:[a-z\d](?:[a-z\d-]*[a-z\d])?\.)+[a-z][a-z\d-]*$/u;

const loopback = (hostname: string) =>
  hostname === "localhost" || hostname === "127.0.0.1";

const port = (endpoint: URL) =>
  endpoint.port || (endpoint.protocol === "https:" ? "443" : "80");

const secureUrl = (raw: string, origin: URL, hasSecretHeaders: boolean) => {
  // oxlint-disable-next-line eslint/no-control-regex -- URL parser whitespace rewriting is unsafe for signed URLs.
  if (/[\u0000-\u0020\u007F\\#]/u.test(raw) || !/^https?:\/\//iu.test(raw)) {
    return;
  }

  const url = Option.getOrUndefined(parseUrl(raw));

  if (url === undefined || url.username !== "" || url.password !== "") {
    return;
  }

  if (
    loopback(url.hostname) &&
    url.hostname === origin.hostname &&
    port(url) === port(origin) &&
    (url.protocol === "https:" || !hasSecretHeaders)
  ) {
    return url;
  }

  if (
    url.protocol === "https:" &&
    dnsName.test(url.hostname) &&
    !url.hostname.endsWith(".localhost") &&
    !url.hostname.endsWith(".local") &&
    !url.hostname.endsWith(".internal")
  ) {
    return url;
  }
};

const chunkError = (
  queryId: string,
  message: string,
  kind: SessionError["kind"] = "protocol"
) => new SessionError({ kind, message, operation: "chunk", queryId });

interface ChunkFailure {
  readonly error: SessionError;
  readonly retryAfter?: Duration.Duration | undefined;
}

const normalizeChunkFailure = (
  error: SessionError | ChunkFailure
): ChunkFailure => (error instanceof SessionError ? { error } : error);

const retryableStatuses = new Set([408, 429, 500, 502, 503, 504]);
const downloadDeadlineMs = 60_000;

const chunkRetry = {
  schedule: Schedule.exponential("250 millis").pipe(
    Schedule.upTo({ times: 2 }),
    Schedule.setInputType<ChunkFailure>(),
    Schedule.modifyDelay(({ duration, input }) =>
      Effect.succeed(
        input.retryAfter === undefined
          ? duration
          : Duration.max(duration, input.retryAfter)
      )
    )
  ),
  while: ({ error }: ChunkFailure) =>
    error.kind === "transport" ||
    (error.status !== undefined && retryableStatuses.has(error.status)),
};

const retryAfter = Effect.fnUntraced(function* retryAfter(
  status: number,
  header: string | undefined
) {
  if ((status !== 429 && status !== 503) || header === undefined) {
    return;
  }

  const requestedDelay = yield* readRetryAfter(header);

  return requestedDelay === undefined
    ? undefined
    : Duration.min(requestedDelay, Duration.millis(downloadDeadlineMs + 1));
});

const FetchCause = Schema.Struct({
  cause: Schema.Struct({ code: Schema.String }),
});

const hasFetchCause = Schema.is(FetchCause);

const bodyReadError = (
  queryId: string,
  encoding: string | undefined,
  code: string | undefined
) => {
  const corrupt =
    code?.startsWith("Z_") === true ||
    (code === undefined && /\bgzip\b/iu.test(encoding ?? ""));

  return corrupt
    ? chunkError(queryId, "Snowflake result chunk contains invalid gzip")
    : chunkError(
        queryId,
        "Snowflake result chunk body could not be read",
        "transport"
      );
};

const normalizeHeaders = (
  source: typeof StorageHeaders.Type | undefined,
  qrmk: string | undefined
) => {
  const supplied = Object.entries(source ?? {});
  const headers: Record<string, string> = {};

  const entries =
    supplied.length === 0 && qrmk
      ? ([
          [SseAlgorithm, "AES256"],
          [SseKey, qrmk],
        ] as const)
      : supplied;

  for (const [rawName, value] of entries) {
    const name = rawName.toLowerCase();

    if (
      !allowedHeaders.has(name) ||
      Object.hasOwn(headers, name) ||
      value.length === 0 ||
      value.length > 8192 ||
      /[^\u0020-\u007E]/u.test(value) ||
      value.trim() !== value
    ) {
      return;
    }

    headers[name] = value;
  }

  return headers;
};

// One instance per standalone client or pool, including its future logins.
// Updates are synchronous. Never wait while holding a partial chunk or an
// out-of-order result, because the consumer may be waiting for another read.
export interface ChunkBytes {
  readonly limit: number;
  decoded: number;
  encoded: number;
}

export const chunkBudgetState = (limit = maxArrowBytes): ChunkBytes => ({
  decoded: 0,
  encoded: 0,
  limit,
});

export const ChunkBudget = Context.Reference<ChunkBytes | undefined>(
  "@rc312/snowflake/ChunkBudget",
  { defaultValue: constUndefined }
);

const available = (budget: ChunkBytes) =>
  budget.limit - budget.decoded - budget.encoded;

const capacityError = (queryId: string) =>
  chunkError(
    queryId,
    "Snowflake prefetched chunks exceeded the byte limit. Reduce concurrent reads or the result chunk size."
  );

interface ReadWindow {
  readonly budget: ChunkBytes;
  readonly limit: number;
  decoded: number;
}

const releaseBytes = (window: ReadWindow, size: number) => {
  window.decoded -= size;
  window.budget.decoded -= size;
};

const ChunkWindow = Context.Reference<ReadWindow | undefined>(
  "@rc312/snowflake/ChunkWindow",
  { defaultValue: constUndefined }
);

export const chunkTail = <A>(
  chunks: readonly SessionChunk[],
  decode: (
    bytes: Uint8Array,
    expectedRows: number,
    chunkIndex: number
  ) => Effect.Effect<A, SessionError>,
  concurrency: number,
  limit = maxArrowBytes
) =>
  Stream.suspend(() => {
    const budget = chunks[0]?.budget ?? chunkBudgetState();
    const window = { budget, decoded: 0, limit };

    let largest = 1;

    for (const chunk of chunks) {
      largest = Math.max(
        largest,
        chunk.uncompressedSize ?? chunk.compressedSize ?? 0
      );
    }

    // Size metadata is advisory. Reduce parallelism for large chunks, then
    // enforce the true aggregate on the stream even when sizes are omitted.
    const parallel = Math.max(
      1,
      Math.min(
        concurrency,
        Math.floor(Math.min(limit, available(budget)) / largest)
      )
    );

    return Stream.fromArray(chunks).pipe(
      Stream.zipWithIndex,
      Stream.mapEffect(
        ([chunk, index]) =>
          chunk.download.pipe(
            Effect.flatMap((bytes) => {
              const size = bytes.byteLength;

              return decode(bytes, chunk.rowCount, index + 1).pipe(
                Effect.map((value) => ({ size, value }))
              );
            })
          ),
        { concurrency: parallel }
      ),
      Stream.map(({ size, value }) => {
        releaseBytes(window, size);

        return value;
      }),
      Stream.provideService(ChunkWindow, window),
      // After worker finalizers, release decoded pages abandoned by an early
      // return, a failed decoder, or a cancelled out-of-order download.
      Stream.ensuring(Effect.sync(() => releaseBytes(window, window.decoded)))
    );
  });

const collectBytes = Effect.fnUntraced(function* collectBytes(
  source: Stream.Stream<Uint8Array, SessionError>,
  queryId: string,
  limit: number
) {
  const window = yield* ChunkWindow;
  let retained = 0;

  return yield* source.pipe(
    Stream.runFoldEffect(
      () => ({ blocks: new Array<Uint8Array>(), bytes: 0 }),
      (collected, block) => {
        collected.bytes += block.byteLength;

        if (collected.bytes > limit) {
          return Effect.fail(
            chunkError(
              queryId,
              "Snowflake result chunk exceeded its byte limit"
            )
          );
        }

        if (window !== undefined) {
          if (
            block.byteLength > available(window.budget) ||
            block.byteLength > window.limit - window.decoded
          ) {
            return Effect.fail(capacityError(queryId));
          }

          window.decoded += block.byteLength;
          window.budget.decoded += block.byteLength;
          retained += block.byteLength;
        }

        collected.blocks.push(block);

        return Effect.succeed(collected);
      }
    ),
    Effect.map(({ blocks, bytes }) => {
      if (blocks.length === 1) {
        return blocks[0] ?? new Uint8Array(0);
      }

      const output = new Uint8Array(bytes);
      let offset = 0;

      for (const block of blocks) {
        output.set(block, offset);
        offset += block.byteLength;
      }

      return output;
    }),
    Effect.onError(() =>
      Effect.sync(() => {
        // Release partial downloads before a transient failure retries.
        if (window !== undefined) {
          releaseBytes(window, retained);
        }
      })
    )
  );
});

const signature = Sink.fold(
  () => ({ blocks: new Array<Uint8Array>(), bytes: 0 }),
  ({ bytes }) => bytes < 2,
  (prefix, block: Uint8Array) => {
    if (block.length > 0) {
      prefix.blocks.push(block);
      prefix.bytes += block.length;
    }

    return Effect.succeed(prefix);
  }
);

const compressedPieces = function* compressedPieces(
  bytes: Uint8Array
): Iterable<BufferSource> {
  const { buffer, byteOffset, byteLength } = bytes;
  const blockLength = 16 * 1024;

  // Bound individual writes so decompression can observe the output byte cap
  // without buffering the entire encoded payload or copying Fetch's blocks.
  for (let offset = 0; offset < byteLength; offset += blockLength) {
    const length = Math.min(byteLength - offset, blockLength);

    yield buffer instanceof ArrayBuffer
      ? new Uint8Array(buffer, byteOffset + offset, length)
      : new Uint8Array(bytes.subarray(offset, offset + length));
  }
};

// The inflater writes each piece before pulling the next. Account for the
// input block while those views keep it alive, alongside any inflated output.
const gzipBlock = (
  block: Uint8Array,
  queryId: string,
  budget: ChunkBytes | undefined
) => {
  if (budget === undefined) {
    return Stream.fromIterable(compressedPieces(block));
  }

  const size = block.byteLength;

  return Stream.fromIterableEffect(
    Effect.acquireRelease(
      Effect.suspend(() => {
        if (size > available(budget)) {
          return Effect.fail(capacityError(queryId));
        }

        budget.encoded += size;

        return Effect.succeed(compressedPieces(block));
      }),
      () =>
        Effect.sync(() => {
          budget.encoded -= size;
        })
    )
  ).pipe(Stream.scoped);
};

/** Read bytes from Fetch, including storage responses with a bare gzip body. */
const readSessionChunkBody = Effect.fnUntraced(function* readSessionChunkBody(
  source: Stream.Stream<Uint8Array, SessionError>,
  queryId: string,
  limit = maxArrowBytes
) {
  const [{ blocks }, rest] = yield* Stream.peel(source, signature);
  const [first, second] = blocks;
  const complete = Stream.concat(Stream.fromArray(blocks), rest);

  if (first?.[0] !== 0x1f || (first[1] ?? second?.[0]) !== 0x8b) {
    return yield* collectBytes(complete, queryId, limit);
  }

  const gzip = yield* Effect.try({
    catch: () =>
      chunkError(queryId, "Snowflake result chunk gzip is unavailable"),
    try: () => new DecompressionStream("gzip"),
  });

  const window = yield* ChunkWindow;
  let encodedBytes = 0;

  const decoded = complete.pipe(
    Stream.mapEffect((block) => {
      encodedBytes += block.byteLength;

      return encodedBytes > limit
        ? Effect.fail(
            chunkError(
              queryId,
              "Snowflake result chunk exceeded its byte limit"
            )
          )
        : Effect.succeed(block);
    }),
    Stream.flatMap((block) => gzipBlock(block, queryId, window?.budget)),
    Stream.pipeThroughChannel(
      Channel.fromTransformStream<
        SessionError,
        BufferSource,
        Uint8Array,
        SessionError
      >({
        evaluate: () => gzip,
        onError: () =>
          chunkError(queryId, "Snowflake result chunk contains invalid gzip"),
      })
    )
  );

  return yield* collectBytes(decoded, queryId, limit);
});

export { readSessionChunkBody as readSessionArrowChunkBody };

const fetchChunk = Effect.fnUntraced(function* fetchChunk(
  url: string,
  headers: Readonly<Record<string, string>>,
  queryId: string,
  rowCount: number
) {
  const http = yield* HttpClient.HttpClient;

  const response = yield* HttpClient.withScope(http)
    .get(url, { headers })
    .pipe(
      Effect.mapError(() =>
        chunkError(
          queryId,
          "Snowflake result chunk request failed",
          "transport"
        )
      )
    );

  if (response.status !== 200) {
    const error = new SessionError({
      kind: "http",
      message: "Snowflake result chunk returned an unsuccessful HTTP status",
      operation: "chunk",
      queryId,
      status: response.status,
    });

    return yield* Effect.fail({
      error,
      retryAfter: yield* retryAfter(
        response.status,
        response.headers["retry-after"]
      ),
    });
  }

  if (Number(response.headers["content-length"]) > maxArrowBytes) {
    return yield* chunkError(
      queryId,
      "Snowflake result chunk exceeded its byte limit"
    );
  }

  const bytes = yield* readSessionChunkBody(
    response.stream.pipe(
      Stream.mapError(({ reason }) => {
        const cause = Predicate.hasProperty(reason, "cause")
          ? reason.cause
          : undefined;

        return bodyReadError(
          queryId,
          response.headers["content-encoding"],
          hasFetchCause(cause) ? cause.cause.code : undefined
        );
      })
    ),
    queryId
  );

  if (rowCount !== 0 && bytes.length === 0) {
    return yield* chunkError(
      queryId,
      "Snowflake result chunk returned an empty body"
    );
  }

  return bytes;
}, Effect.mapError(normalizeChunkFailure));

const downloadChunk = (
  url: string,
  headers: Readonly<Record<string, string>>,
  fetch: typeof globalThis.fetch | undefined,
  queryId: string,
  rowCount: number
) => {
  const download = fetchChunk(url, headers, queryId, rowCount).pipe(
    Effect.scoped,
    Effect.retry(chunkRetry),
    Effect.mapError(({ error }) => error),
    Effect.provide(FetchHttpClient.layer),
    Effect.provideService(FetchHttpClient.RequestInit, {
      credentials: "omit",
      // Manual mode distinguishes a redirect from a fetch failure without following it.
      redirect: "manual",
      referrerPolicy: "no-referrer",
    }),
    Effect.provideService(HttpClient.TracerDisabledWhen, () => true),
    Effect.timeoutOrElse({
      duration: Duration.millis(downloadDeadlineMs),
      orElse: () =>
        Effect.fail(
          new SessionError({
            kind: "transport",
            message: "Snowflake result chunk request timed out",
            operation: "chunk",
            queryId,
            timedOut: true,
          })
        ),
    }),
    traceResultStage("download", queryId)
  );

  return fetch === undefined
    ? download
    : download.pipe(Effect.provideService(FetchHttpClient.Fetch, fetch));
};

export const prepareChunks = Effect.fnUntraced(function* prepareChunks(
  queryId: string,
  descriptors: readonly (typeof ChunkDescriptor.Type)[],
  origin: string,
  fetchOverride: typeof globalThis.fetch | undefined,
  sourceHeaders?: typeof StorageHeaders.Type,
  qrmk?: string
) {
  const headers = normalizeHeaders(sourceHeaders, qrmk);

  if (headers === undefined) {
    return yield* chunkError(
      queryId,
      "Snowflake returned invalid result chunk headers"
    );
  }

  const chunks: SessionChunk[] = [];
  const budget = yield* ChunkBudget;
  const sessionOrigin = new URL(origin);
  const hasSecretHeaders = Object.keys(headers).length > 0;

  for (const [index, descriptor] of descriptors.entries()) {
    const { compressedSize, rowCount, uncompressedSize } = descriptor;
    const url = secureUrl(descriptor.url, sessionOrigin, hasSecretHeaders);

    if (url === undefined) {
      return yield* chunkError(
        queryId,
        "Snowflake returned an unsafe result chunk URL"
      );
    }

    chunks.push({
      budget,
      compressedSize,
      // Passing a URL object to HttpClient would reserialize the signed query.
      download: downloadChunk(
        url.href,
        headers,
        fetchOverride,
        queryId,
        rowCount
      ).pipe(
        Effect.mapError(
          // oxlint-disable-next-line promise/prefer-await-to-callbacks -- This maps the typed failure channel.
          (error) =>
            new SessionError({
              ...error,
              chunkIndex: index + 1,
              message: error.message,
            })
        )
      ),
      rowCount,
      uncompressedSize,
    });
  }

  return chunks;
});
