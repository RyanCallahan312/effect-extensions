import { createServerFn } from "@tanstack/react-start";
import { createClientRpc } from "@tanstack/react-start/client-rpc";
import { runWithStartContext } from "@tanstack/start-storage-context";
import { Predicate, Schema } from "effect";

export type TransportFetch = (
  input: string | URL | Request,
  init?: RequestInit
) => Promise<Response>;

interface TransportRecord {
  [key: string]: TransportValue;
}

type TransportValue =
  | boolean
  | null
  | number
  | string
  | TransportRecord
  | readonly TransportValue[]
  | undefined;

type TransportResult = Response | TransportValue;

const startContext = () => ({
  contextAfterGlobalMiddlewares: {},
  executedRequestMiddlewares: new Set(),
  getRouter: () => {
    throw new Error("This fixture must not access a router");
  },
  handlerType: "serverFn" as const,
  request: new Request("http://localhost/_server/fixture"),
  startOptions: {},
});

/**
 * Invokes the real Start client RPC helper while supplying only the network
 * boundary. The supplied fetch routes to the real endpoint discovered via SSR,
 * so the RPC helper's synthetic URL is used only for its query string.
 */
export const invokeClientRpc = async (
  id: string,
  data: TransportValue,
  fetch: TransportFetch,
  method: "GET" | "POST" = "POST"
): Promise<TransportResult> =>
  await runWithStartContext(
    startContext(),
    async (): Promise<TransportResult> => {
      const result: unknown = await createClientRpc(id)({
        data,
        fetch,
        method,
      });

      return Schema.decodeUnknownSync(
        Schema.Union([
          Schema.instanceOf(Response),
          Schema.Json,
          Schema.Undefined,
        ])
      )(result);
    }
  );

type CompiledClientHandler = (
  extractedFn: ReturnType<typeof createClientRpc>,
  serverFn: (context: { data: TransportValue }) => TransportValue
) => (options?: {
  data?: TransportValue;
  fetch?: TransportFetch;
}) => Promise<TransportResult>;

/**
 * Builds the runtime shape produced by TanStack Start's compiler. This keeps
 * rejection assertions at the public createServerFn boundary rather than only
 * inspecting the lower-level RPC envelope.
 */
export const invokeTransformedClientServerFn = async (
  id: string,
  data: TransportValue,
  fetch: TransportFetch
): Promise<TransportResult> => {
  const builder = createServerFn({ method: "POST" });

  // SAFETY: The compiler supplies the extracted RPC as the first handler
  // argument; the public declaration only exposes the source-level overload.
  const compiledHandler = Schema.decodeUnknownSync(
    Schema.declare<CompiledClientHandler>(
      (value): value is CompiledClientHandler => Predicate.isFunction(value)
    )
  )(builder.handler);

  const serverFn = compiledHandler(
    createClientRpc(id),
    ({ data: input }) => input
  );

  return await runWithStartContext(
    startContext(),
    async () => await serverFn({ data, fetch })
  );
};
