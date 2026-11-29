import { Effect, Exit, Scope } from "effect";
import { useLayoutEffect, useRef } from "react";

/** Event handlers start work; React's unmount commit interrupts it. */
export const useComponentRunner = () => {
  const owner = useRef<Scope.Closeable | null>(null);

  useLayoutEffect(() => {
    const scope = Scope.makeUnsafe("parallel");
    owner.current = scope;

    return () => {
      owner.current = null;
      Effect.runFork(Scope.close(scope, Exit.void));
    };
  }, []);

  return (work: Effect.Effect<void>) => {
    if (owner.current) {
      Effect.runSync(Effect.forkIn(work, owner.current));
    }
  };
};
