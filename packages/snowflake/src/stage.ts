import { Option, Predicate, Schema } from "effect";

import { validObjectPath } from "./internal/identifier.ts";
import { SessionError } from "./internal/session-error.ts";
import type { ConnectorResult, openSession } from "./session-js.ts";
import { quoteIdentifierPath } from "./sql.ts";

type IdentifierPath = readonly [string, ...string[]];

type CopyClient = Pick<Awaited<ReturnType<typeof openSession>>, "execute">;

type CopyRequestOptions = Pick<
  NonNullable<Parameters<CopyClient["execute"]>[2]>,
  "queryTag" | "signal"
>;

export interface StageLocation {
  readonly name: IdentifierPath;
  /** Directory relative to the stage root. An omitted or empty prefix uses the root. */
  readonly prefix?: string;
}

export interface LoadCsvOptions {
  /** Select immutable staged files relative to the source prefix. */
  readonly files: readonly [string, ...string[]];
  /** Skip an entire invalid file and continue with the other selected files. */
  readonly skipInvalidFiles?: boolean;
  readonly source: StageLocation;
  readonly table: IdentifierPath;
}

export interface ExportCsvOptions {
  readonly destination: StageLocation;
  readonly table: IdentifierPath;
}

const nonnegativeCount = Schema.BigInt.check(
  Schema.isGreaterThanOrEqualToBigInt(0n)
);

const loadFileSchema = Schema.Struct({
  errors_seen: nonnegativeCount,
  file: Schema.String,
  first_error: Schema.NullOr(Schema.String),
  rows_loaded: nonnegativeCount,
  rows_parsed: nonnegativeCount,
  status: Schema.String,
});

const exportFileSchema = Schema.Struct({
  file_name: Schema.String,
  file_size: nonnegativeCount,
  row_count: nonnegativeCount,
});

export interface LoadedCsvFile {
  readonly errorsSeen: bigint;
  readonly file: string;
  readonly firstError: string | null;
  readonly rowsLoaded: bigint;
  readonly rowsParsed: bigint;
  /** Snowflake's per-file status, including LOAD_SKIPPED. */
  readonly status: string;
}

export interface ExportedCsvFile {
  readonly bytes: bigint;
  readonly file: string;
  readonly rows: bigint;
}

export interface CsvCopyResult<File> {
  readonly queryId: string;
  readonly files: readonly File[];
}

const pathSegment = /^[A-Za-z0-9_=-][A-Za-z0-9_.=-]*$/u;

const validatePath = (path: string) => {
  if (
    !Predicate.isString(path) ||
    path.split("/").some((part) => !pathSegment.test(part))
  ) {
    throw new TypeError(
      "Snowflake stage paths require nonempty portable path segments"
    );
  }

  return path;
};

const objectPath = (parts: IdentifierPath) => {
  if (!validObjectPath(parts)) {
    throw new TypeError(
      "Snowflake COPY requires one to three valid identifier parts"
    );
  }

  return quoteIdentifierPath(...parts);
};

const stagePath = ({ name, prefix }: StageLocation) => {
  const root = `@${objectPath(name)}/`;

  return prefix === undefined || prefix === ""
    ? root
    : `${root}${validatePath(prefix)}/`;
};

const csv = `FILE_FORMAT = (TYPE = CSV FIELD_OPTIONALLY_ENCLOSED_BY = '"')`;

const loadSql = ({
  files,
  skipInvalidFiles,
  source,
  table,
}: LoadCsvOptions) => {
  if (
    !Array.isArray(files) ||
    files.length < 1 ||
    files.length > 1000 ||
    new Set(files).size !== files.length
  ) {
    throw new TypeError(
      "Snowflake COPY requires 1 through 1000 distinct file names"
    );
  }

  const names = Array.from(files, (file) => `'${validatePath(file)}'`).join(
    ", "
  );

  const onError = skipInvalidFiles === true ? "SKIP_FILE" : "ABORT_STATEMENT";

  return `COPY INTO ${objectPath(table)} FROM ${stagePath(source)} FILES = (${names}) ${csv} ON_ERROR = ${onError} FORCE = FALSE PURGE = FALSE`;
};

const exportSql = ({ destination, table }: ExportCsvOptions) =>
  `COPY INTO ${stagePath(destination)} FROM ${objectPath(table)} ${csv} INCLUDE_QUERY_ID = TRUE OVERWRITE = FALSE DETAILED_OUTPUT = TRUE`;

const decodeLoaded = Schema.decodeUnknownOption(loadFileSchema);
const decodeExported = Schema.decodeUnknownOption(exportFileSchema);

const unreadableResult = (queryId: string) =>
  new SessionError({
    kind: "protocol",
    message: "Snowflake COPY returned an unreadable file result",
    operation: "decode",
    queryId,
  });

const copyRows = (result: ConnectorResult) => {
  const names = result.names.map((name) => name.toLowerCase());

  if (new Set(names).size !== names.length) {
    throw unreadableResult(result.queryId);
  }

  const rows = result.batches.flatMap((batch) =>
    Array.from({ length: batch.numRows }, (_, row) => {
      try {
        return Object.fromEntries(
          names.map((name, column) => [name, batch.get(row, column)])
        );
      } catch {
        throw unreadableResult(result.queryId);
      }
    })
  );

  if (rows.length !== result.numRows) {
    throw unreadableResult(result.queryId);
  }

  return rows;
};

/** Load files from a named stage and return the query ID for reconciliation. */
export const loadCsvResult = async (
  client: CopyClient,
  options: LoadCsvOptions,
  request?: CopyRequestOptions
): Promise<CsvCopyResult<LoadedCsvFile>> => {
  const result = await client.execute(loadSql(options), [], request);
  const rows = copyRows(result);

  if (
    result.names.length === 1 &&
    rows.length === 1 &&
    rows[0]?.status === "Copy executed with 0 files processed."
  ) {
    return { files: [], queryId: result.queryId };
  }

  const files = rows.map((row) => {
    const file = Option.getOrThrowWith(decodeLoaded(row), () =>
      unreadableResult(result.queryId)
    );

    return {
      errorsSeen: file.errors_seen,
      file: file.file,
      firstError: file.first_error,
      rowsLoaded: file.rows_loaded,
      rowsParsed: file.rows_parsed,
      status: file.status,
    };
  });

  return { files, queryId: result.queryId };
};

/** Load files already present on a named stage. Report every file returned by Snowflake. */
export const loadCsv = async (
  client: CopyClient,
  options: LoadCsvOptions,
  request?: CopyRequestOptions
): Promise<readonly LoadedCsvFile[]> => {
  const { files } = await loadCsvResult(client, options, request);

  return files;
};

/** Export a table to a named stage and return the query ID for reconciliation. */
export const exportCsvResult = async (
  client: CopyClient,
  options: ExportCsvOptions,
  request?: CopyRequestOptions
): Promise<CsvCopyResult<ExportedCsvFile>> => {
  const result = await client.execute(exportSql(options), [], request);
  const rows = copyRows(result);

  const files = rows.map((row) => {
    const file = Option.getOrThrowWith(decodeExported(row), () =>
      unreadableResult(result.queryId)
    );

    return {
      bytes: file.file_size,
      file: file.file_name,
      rows: file.row_count,
    };
  });

  return { files, queryId: result.queryId };
};

/** Export a table to CSV files on a named stage and report the resulting files. */
export const exportCsv = async (
  client: CopyClient,
  options: ExportCsvOptions,
  request?: CopyRequestOptions
): Promise<readonly ExportedCsvFile[]> => {
  const { files } = await exportCsvResult(client, options, request);

  return files;
};
