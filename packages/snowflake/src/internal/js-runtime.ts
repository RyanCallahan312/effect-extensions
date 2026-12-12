import { Effect, Layer, Stream } from "effect";
import type { Context, ManagedRuntime } from "effect";
import { FetchHttpClient } from "effect/http";

import { CurrentQueryTag } from "../query-tag.ts";

/** Supply a token for a request or login. The signal aborts when acquisition is interrupted. */
export type SnowflakeTokenProvider = (signal: AbortSignal) => Promise<string>;

export const withFetch = <R, E>(
  layer: Layer.Layer<R, E>,
  fetch?: typeof globalThis.fetch
) =>
  fetch === undefined
    ? layer
    : layer.pipe(
        Layer.provideMerge(Layer.succeed(FetchHttpClient.Fetch, fetch))
      );

export const singleBatch = <A>(batch: A): Iterator<A> => [batch].values();

export const rowsInBatch = <A>(batch: readonly A[]): Iterator<A> =>
  batch.values();

type AbortObserver = (signal: AbortSignal) => void;

interface CallerAbortObservers {
  readonly mirror: AbortSignal;
  readonly observers: Set<AbortObserver>;
  readonly onAbort: () => void;
}

const callerAbortObservers = new WeakMap<AbortSignal, CallerAbortObservers>();

// Forward from a private native mirror so ordinary caller listeners cannot
// prevent cancellation. Only the caller signal keys this reusable mirror.
const observeCallerAbort = (signal: AbortSignal, observe: AbortObserver) => {
  let entry = callerAbortObservers.get(signal);

  if (entry === undefined) {
    const mirror = AbortSignal.any([signal]);
    const observers = new Set<AbortObserver>();

    const onAbort = () => {
      for (const observer of observers) {
        observer(mirror);
      }
    };

    entry = { mirror, observers, onAbort };
    callerAbortObservers.set(signal, entry);
  }

  const { mirror, observers, onAbort } = entry;

  if (observers.size === 0) {
    mirror.addEventListener("abort", onAbort, { once: true });
  }

  observers.add(observe);

  return () => {
    if (observers.delete(observe) && observers.size === 0) {
      mirror.removeEventListener("abort", onAbort);
    }
  };
};

export const manageClient = <
  R,
  E,
  Service,
  Request extends { readonly signal?: AbortSignal; readonly queryTag?: string },
>(
  runtime: ManagedRuntime.ManagedRuntime<R, E>,
  select: (context: Context.Context<R>, request?: Request) => Service,
  options?: {
    readonly normalize?: (failure: Error) => Error;
    /** A callback owns its own readers and abort relays, sharing its parent runtime. */
    readonly borrowedRuntime?: boolean;
    readonly defaultQueryTag?: string | undefined;
  }
) => {
  const lifetime = new AbortController();

  const relays = new Map<
    AbortController,
    {
      readonly abort: AbortObserver;
      readonly caller: AbortSignal | undefined;
    }
  >();

  const readers = new Set<() => Promise<IteratorResult<unknown>>>();
  const queries = new Set<Promise<unknown>>();
  let closing: Promise<void> | undefined;

  const querySignal = (request?: Request, mayAbort?: () => boolean) => {
    lifetime.signal.throwIfAborted();
    const caller = request?.signal;
    caller?.throwIfAborted();
    const controller = new AbortController();
    let detachCaller: (() => void) | undefined;

    const release = () => {
      relays.delete(controller);
      detachCaller?.();
    };

    const abort = (source: AbortSignal) => {
      release();

      if (mayAbort?.() !== false) {
        controller.abort(source.reason);
      }
    };

    if (caller !== undefined) {
      detachCaller = observeCallerAbort(caller, (source) => {
        if (!lifetime.signal.aborted) {
          abort(source);
        }
      });
    }

    relays.set(controller, { abort, caller });

    return { release, signal: controller.signal };
  };

  const tagFor = (request?: Request) =>
    request?.queryTag === undefined
      ? options?.defaultQueryTag
      : request.queryTag;

  const run = async <A, CallError>(
    operation: (client: Service) => Effect.Effect<A, CallError, R>,
    request?: Request,
    mayAbort?: () => boolean
  ) => {
    const { release, signal } = querySignal(request, mayAbort);
    let task: Promise<A> | undefined;

    try {
      const tag = tagFor(request);

      const program = Effect.contextWith((context: Context.Context<R>) =>
        operation(select(context, request))
      );

      task = runtime.runPromise(
        tag === undefined
          ? program
          : Effect.provideService(program, CurrentQueryTag, tag),
        { signal }
      );
      queries.add(task);

      return await task;
    } catch (error) {
      signal.throwIfAborted();
      throw error instanceof Error
        ? (options?.normalize?.(error) ?? error)
        : error;
    } finally {
      release();

      if (task !== undefined) {
        queries.delete(task);
      }
    }
  };

  const startReader = <Chunk, A, StreamError>(
    operation: (client: Service) => Stream.Stream<Chunk, StreamError>,
    iteratorFor: (chunk: Chunk) => Iterator<A>,
    request?: Request
  ) => {
    const { release, signal } = querySignal(request);

    let reader: AsyncIterator<Chunk> | undefined;

    try {
      const source = Stream.unwrap(
        runtime.contextEffect.pipe(
          Effect.map((context) => operation(select(context, request)))
        )
      );

      const tag = tagFor(request);

      const stream =
        tag === undefined
          ? source
          : Stream.provideService(source, CurrentQueryTag, tag);

      signal.throwIfAborted();
      reader = Stream.toAsyncIterable(stream)[Symbol.asyncIterator]();
    } catch (error) {
      release();
      throw error;
    }

    const listener = new AbortController();
    let buffered: Iterator<A> | undefined;
    let pulled = Promise.resolve(true);
    let stopped: Promise<IteratorResult<A>> | undefined;

    const stop = (): Promise<IteratorResult<A>> => {
      stopped ??= (async (): Promise<IteratorResult<A>> => {
        await Promise.resolve();
        listener.abort();
        buffered = undefined;
        const current = reader;
        reader = undefined;

        try {
          await current?.return?.();

          return { done: true, value: undefined };
        } finally {
          release();
          readers.delete(stop);
        }
      })();

      return stopped;
    };

    const stopAfterFailure = async () => {
      try {
        await stop();
      } catch {
        // Keep the read failure or abort reason. An explicit iterator return
        // can still observe the original cleanup rejection.
      }
    };

    readers.add(stop);
    signal.addEventListener("abort", stopAfterFailure, {
      once: true,
      signal: listener.signal,
    });

    const takeBuffered = () => {
      const item = buffered?.next();

      if (item && !item.done) {
        return item;
      }

      buffered = undefined;
    };

    const readNext = async (): Promise<IteratorResult<A>> => {
      for (;;) {
        signal.throwIfAborted();

        if (stopped !== undefined || reader === undefined) {
          return stop();
        }

        const item = takeBuffered();

        if (item) {
          return item;
        }

        try {
          // oxlint-disable-next-line eslint/no-await-in-loop -- Each pull may yield an empty batch.
          const chunk = await reader.next();
          signal.throwIfAborted();

          if (chunk.done || stopped !== undefined) {
            return stop();
          }

          buffered = iteratorFor(chunk.value);
        } catch (error) {
          // oxlint-disable-next-line eslint/no-await-in-loop -- Release this reader before reporting its failure.
          await stopAfterFailure();
          signal.throwIfAborted();
          throw error instanceof Error
            ? (options?.normalize?.(error) ?? error)
            : error;
        }
      }
    };

    let queued = 0;

    const settled = () => {
      queued -= 1;

      return true;
    };

    const next = () => {
      // The public async iterator already wraps this result in a Promise.
      // Skip the pull queue only when no earlier call can own this row.
      if (queued === 0 && buffered !== undefined && stopped === undefined) {
        signal.throwIfAborted();
        const item = takeBuffered();

        if (item) {
          return item;
        }
      }

      queued += 1;
      // Queue each pull behind one predecessor. Only its successor wakes up.
      // oxlint-disable-next-line promise/prefer-await-to-then -- Save the next queue tail synchronously.
      const result = pulled.then(readNext);
      // oxlint-disable-next-line promise/prefer-await-to-then -- The queue tail resolves even when this reader rejects.
      pulled = result.then(settled, settled);

      return result;
    };

    return { next, return: stop };
  };

  const asAsyncIterable = <Chunk, A, StreamError>(
    operation: (client: Service) => Stream.Stream<Chunk, StreamError>,
    iteratorFor: (chunk: Chunk) => Iterator<A>,
    request?: Request
  ): AsyncIterable<A> => ({
    [Symbol.asyncIterator]() {
      lifetime.signal.throwIfAborted();
      request?.signal?.throwIfAborted();

      let reader:
        | ReturnType<typeof startReader<Chunk, A, StreamError>>
        | undefined;

      let returnedBeforePull = false;

      return {
        // oxlint-disable-next-line require-await -- Wrap buffered rows and synchronous aborts in the async iterator contract.
        async next() {
          if (returnedBeforePull) {
            return { done: true, value: undefined };
          }

          reader ??= startReader(operation, iteratorFor, request);

          return reader.next();
        },
        async return() {
          if (reader !== undefined) {
            return await reader.return();
          }

          returnedBeforePull = true;

          return { done: true, value: undefined };
        },
      };
    },
  });

  const dispose = async () => {
    // Let close publish its stable promise and abort the client first.
    await Promise.resolve();

    const [stopped] = await Promise.all([
      Promise.allSettled(Array.from(readers, (stop) => stop())),
      Promise.allSettled(queries),
    ]);

    if (!options?.borrowedRuntime) {
      await runtime.dispose();
    }

    for (const result of stopped) {
      if (result.status === "rejected") {
        throw result.reason;
      }
    }
  };

  const close = () => {
    if (closing === undefined) {
      closing = dispose();
      const reason = new Error("Snowflake client closed");
      lifetime.abort(reason);

      // A relay listener can abort another caller while close is broadcasting.
      const pending = Array.from(relays.values(), ({ abort, caller }) => ({
        abort,
        source: caller?.aborted ? caller : lifetime.signal,
      }));

      for (const { abort, source } of pending) {
        abort(source);
      }
    }

    return closing;
  };

  return { asAsyncIterable, close, run };
};
