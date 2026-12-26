import * as babel from "@babel/core";
import * as Cache from "effect/Cache";
import * as Cause from "effect/Cause";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import type { FileSystem } from "effect/FileSystem";
import * as Result from "effect/Result";
import * as Schema from "effect/Schema";
import * as Semaphore from "effect/Semaphore";
import type { Plugin } from "vite";

const runtimeModule = "@rc312/tss-effect-serverfn/compiler-runtime";

const isBuilderMethod = Schema.is(
  Schema.Literals(["middleware", "validator", "handler"])
);

const isCandidate = Schema.is(Schema.Literals(["validator", "handler"]));
const isFactoryName = Schema.is(Schema.Literal("createEffectServerFn"));
const isValidator = Schema.is(Schema.Literal("validator"));

const noTransform = undefined;
const compilerConcurrency = 4;

class Resolution extends Schema.Class<
  Resolution,
  { readonly brand: unique symbol }
>("Resolution")({
  importer: Schema.String,
  source: Schema.String,
}) {}

class CompilerDiagnostic extends Schema.TaggedError<
  CompilerDiagnostic,
  { readonly brand: unique symbol }
>()("CompilerDiagnostic", { message: Schema.String }) {}

type CompilerFailure = CompilerDiagnostic | Cause.UnknownError;

const foreignFailure = (cause: unknown) => new Cause.UnknownError(cause);

// Why: Keep Vite's original foreign errors and plain compiler errors.
const unwrapFailure = (failure: CompilerFailure) =>
  Cause.isUnknownError(failure) ? failure.cause : new Error(failure.message);

const moduleName = (node: babel.types.Identifier | babel.types.StringLiteral) =>
  babel.types.isIdentifier(node) ? node.name : node.value;

const staticName = (node: babel.types.Node) => {
  if (babel.types.isIdentifier(node)) {
    return node.name;
  }

  return babel.types.isStringLiteral(node) ? node.value : undefined;
};

type BabelMap = NonNullable<
  NonNullable<ReturnType<typeof babel.transformFromAstSync>>["map"]
>;

const isIgnoreList = Schema.is(Schema.Array(Schema.Int));

// Compat: Babel 7 omits ignoreList, Babel 8 exposes readonly arrays, and Vite 8.0 needs mutable sourcesContent.
const viteSourceMap = (map: BabelMap) => {
  const { sourceRoot, ...rest } = map;

  const normalized = {
    ...rest,
    names: [...map.names],
    sources: [...map.sources],
    sourcesContent: map.sourcesContent
      ? [...map.sourcesContent]
      : map.sources.map(() => null),
    ignoreList:
      "ignoreList" in map && isIgnoreList(map.ignoreList)
        ? [...map.ignoreList]
        : [],
  };

  return sourceRoot === undefined ? normalized : { ...normalized, sourceRoot };
};

const parseModule = Effect.fnUntraced(function* parseModule(
  code: string,
  id: string
) {
  const ast = yield* Effect.try({
    catch: foreignFailure,
    try: babel.parseSync.bind(babel, code, {
      babelrc: false,
      configFile: false,
      filename: id,
      parserOpts: {
        plugins: /\.[cm]?ts$/u.test(id)
          ? ["typescript"]
          : ["typescript", "jsx"],
      },
      sourceType: "module",
    }),
  });

  const program = yield* Effect.try({
    catch: foreignFailure,
    try: () => {
      let path: babel.NodePath<babel.types.Program> | undefined;

      if (ast) {
        babel.traverse(ast, {
          Program(programPath) {
            path = programPath;
            programPath.stop();
          },
        });
      }

      return path;
    },
  });

  if (!ast || !program) {
    return yield* new CompilerDiagnostic({
      message: `Unable to parse Effect server functions in ${id}`,
    });
  }

  return { ast, program };
});

type ParsedModule = Effect.Success<ReturnType<typeof parseModule>>;

const resolvedModule = Schema.Struct({ id: Schema.String });
const resolutionOptions = Schema.Struct({ skipSelf: Schema.Literal(true) });

interface CompilerContext {
  readonly resolve: (
    source: string,
    importer: string,
    options: typeof resolutionOptions.Type
  ) => Promise<typeof resolvedModule.Type | null>;
}

type ResolveModule = (
  source: string,
  importer: string
) => Effect.Effect<string | undefined, Cause.UnknownError>;

/**
 * Resolve whether an expression originates from `createEffectServerFn`.
 * Follows lexical bindings, configured builders, and application re-exports;
 * Babel NodePaths preserve scope so shadowed names are not mistaken for imports.
 * Traversal-local visited keys terminate alias and export cycles.
 *
 * @param load - Load an application module with its binding-aware Program path.
 * @param resolve - Resolve imports through Vite's module-resolution rules.
 * @returns An effectful predicate over expressions, with diagnostics for unsupported composition.
 */
const createFactoryResolver = (
  load: (id: string) => Effect.Effect<ParsedModule, CompilerFailure>,
  resolve: ResolveModule
) => {
  const trace = {
    factory: Effect.fnUntraced(function* factory(
      path: babel.NodePath<babel.types.Node | null>,
      id: string,
      seen: ReadonlySet<string> = new Set()
    ): Effect.fn.Return<boolean, CompilerFailure> {
      if (path.isTSAsExpression()) {
        return yield* trace.factory(path.get("expression"), id, seen);
      }

      if (path.isTSSatisfiesExpression()) {
        return yield* trace.factory(path.get("expression"), id, seen);
      }

      if (path.isTSNonNullExpression()) {
        return yield* trace.factory(path.get("expression"), id, seen);
      }

      if (path.isCallExpression()) {
        return yield* trace.factory(path.get("callee"), id, seen);
      }

      if (path.isMemberExpression()) {
        return yield* trace.member(path, id, seen);
      }

      if (path.isImportSpecifier() && path.parentPath.isImportDeclaration()) {
        const { imported } = path.node;

        return yield* trace.imported(
          path.parentPath.node.source.value,
          moduleName(imported),
          id,
          seen
        );
      }

      if (path.isVariableDeclarator()) {
        const init = path.get("init");

        return init.isExpression()
          ? yield* trace.factory(init, id, seen)
          : false;
      }

      if (
        path.isArrowFunctionExpression() &&
        (yield* trace.factory(path.get("body"), id, seen))
      ) {
        return yield* new CompilerDiagnostic({
          message: `Effect factory wrappers are not supported in ${id}; export a configured builder directly`,
        });
      }

      if (!path.isIdentifier()) {
        return false;
      }

      const binding = path.scope.getBinding(path.node.name);
      const key = `${id}:${binding?.scope.uid}:${path.node.name}`;

      if (!binding || seen.has(key)) {
        return false;
      }

      const found = yield* trace.factory(
        binding.path,
        id,
        new Set([...seen, key])
      );

      // Compat: Babel 8 marks named imports as live. Reject assignments in the declaring module.
      if (found && binding.constantViolations.length > 0) {
        return yield* new CompilerDiagnostic({
          message: `Mutable Effect factory binding ${path.node.name} in ${id}; use const`,
        });
      }

      return found;
    }),

    imported: Effect.fnUntraced(function* imported(
      source: string,
      name: string,
      importer: string,
      seen: ReadonlySet<string>
    ): Effect.fn.Return<boolean, CompilerFailure> {
      if (source === "@rc312/tss-effect-serverfn") {
        return isFactoryName(name);
      }

      const id = yield* resolve(source, importer);

      if (
        id === undefined ||
        id.length === 0 ||
        id.includes("/node_modules/") ||
        id.startsWith("\0") ||
        seen.has(`${id}:${name}`)
      ) {
        return false;
      }

      const next = new Set([...seen, `${id}:${name}`]);
      const { program } = yield* load(id);
      const stars: string[] = [];

      for (const statement of program.get("body")) {
        if (statement.isExportAllDeclaration()) {
          stars.push(statement.node.source.value);
        }

        if (!statement.isExportNamedDeclaration()) {
          continue;
        }

        for (const specifier of statement.get("specifiers")) {
          if (
            specifier.isExportSpecifier() &&
            staticName(specifier.node.exported) === name
          ) {
            return statement.node.source
              ? yield* trace.imported(
                  statement.node.source.value,
                  moduleName(specifier.node.local),
                  id,
                  next
                )
              : yield* trace.factory(specifier.get("local"), id, next);
          }
        }

        const declaration = statement.get("declaration");

        if (declaration.isVariableDeclaration()) {
          const exported = declaration
            .get("declarations")
            .find((item) => item.get("id").isIdentifier({ name }));

          if (exported) {
            return yield* trace.factory(exported.get("id"), id, next);
          }
        }
      }

      // Why: Candidates already run concurrently. Forking here would multiply work at every depth.
      let found = false;

      for (const star of stars) {
        if (yield* trace.imported(star, name, id, next)) {
          found = true;
        }
      }

      return found;
    }),

    member: Effect.fnUntraced(function* member(
      path: babel.NodePath<babel.types.MemberExpression>,
      id: string,
      seen: ReadonlySet<string>
    ): Effect.fn.Return<boolean, CompilerFailure> {
      const object = path.get("object");

      if (yield* trace.factory(object, id, seen)) {
        if (
          path.node.computed ||
          !babel.types.isIdentifier(path.node.property) ||
          !isBuilderMethod(path.node.property.name)
        ) {
          return yield* new CompilerDiagnostic({
            message: `Unsupported Effect builder composition in ${id}; use static .middleware(), .validator(), and .handler() calls`,
          });
        }

        return true;
      }

      const binding = object.isIdentifier()
        ? object.scope.getBinding(object.node.name)
        : undefined;

      if (
        !path.node.computed &&
        babel.types.isIdentifier(path.node.property) &&
        binding !== undefined &&
        binding.path.isImportNamespaceSpecifier() &&
        binding.path.parentPath.isImportDeclaration()
      ) {
        return yield* trace.imported(
          binding.path.parentPath.node.source.value,
          path.node.property.name,
          id,
          seen
        );
      }

      return false;
    }),
  };

  return trace.factory;
};

/** Check helper import identity, rather than its local name, to keep lowering idempotent. */
const isAlreadyLowered = (argument: babel.NodePath, helper: string) => {
  if (
    !argument.isCallExpression() ||
    !babel.types.isIdentifier(argument.node.callee)
  ) {
    return false;
  }

  const binding = argument.scope.getBinding(argument.node.callee.name);

  return (
    binding !== undefined &&
    binding.path.isImportSpecifier() &&
    babel.types.isIdentifier(binding.path.node.imported, { name: helper }) &&
    binding.path.parentPath.isImportDeclaration() &&
    binding.path.parentPath.node.source.value === runtimeModule
  );
};

/** Collect syntactic candidates; binding analysis must approve them before rewriting. */
const collectBuilderCalls = (program: babel.NodePath<babel.types.Program>) => {
  const candidates: babel.NodePath<babel.types.CallExpression>[] = [];
  program.traverse({
    CallExpression(path) {
      const { callee } = path.node;

      if (
        babel.types.isMemberExpression(callee) &&
        isCandidate(staticName(callee.property) ?? "")
      ) {
        candidates.push(path);
      }
    },
  });

  return candidates;
};

/**
 * Wrap validated builder arguments with generated runtime helpers in place.
 * Input paths must already be resolved to Effect builders. Fresh import names
 * avoid lexical collisions; previously lowered arguments remain untouched.
 *
 * @returns Whether any nodes changed, or a diagnostic for unsupported methods or arguments.
 */
const lowerBuilderCalls = (
  calls: readonly babel.NodePath<babel.types.CallExpression>[],
  program: babel.NodePath<babel.types.Program>,
  id: string
) => {
  const helpers = new Map<string, babel.types.Identifier>();

  for (const call of calls) {
    const { callee } = call.node;

    if (
      !babel.types.isMemberExpression(callee) ||
      callee.computed ||
      !babel.types.isIdentifier(callee.property)
    ) {
      return Result.fail(
        new CompilerDiagnostic({
          message: `Computed Effect builder methods are unsupported in ${id}`,
        })
      );
    }

    const [argument] = call.get("arguments");

    if (
      call.node.arguments.length !== 1 ||
      argument === undefined ||
      !argument.isExpression()
    ) {
      return Result.fail(
        new CompilerDiagnostic({
          message: `Effect builders require one schema or handler expression before TanStack compilation in ${id}`,
        })
      );
    }

    const helper = isValidator(callee.property.name)
      ? "prepareInput"
      : "effectHandler";

    if (isAlreadyLowered(argument, helper)) {
      continue;
    }

    let local = helpers.get(helper);

    if (!local) {
      local = program.scope.generateUidIdentifier(helper);
      helpers.set(helper, local);
    }

    argument.replaceWith(babel.types.callExpression(local, [argument.node]));
  }

  if (helpers.size === 0) {
    return Result.succeed(false);
  }

  program.unshiftContainer(
    "body",
    babel.types.importDeclaration(
      Array.from(helpers, ([name, local]) =>
        babel.types.importSpecifier(local, babel.types.identifier(name))
      ),
      babel.types.stringLiteral(runtimeModule)
    )
  );

  return Result.succeed(true);
};

export const compilerPlugin = (readFile: FileSystem["readFile"]) => {
  // Why: Keep a leading BOM so Babel's source offsets match the file on disk.
  const utf8 = new TextDecoder("utf-8", { ignoreBOM: true });
  // Why: Vite can run several transforms against the same module cache.
  const moduleSlots = Semaphore.makeUnsafe(compilerConcurrency);

  const modules = Effect.runSync(
    Cache.makeWith(
      (id: string) =>
        // Why: Publish the pending entry before a read can trigger watch invalidation.
        Effect.andThen(Effect.yieldNow, () =>
          readFile(id).pipe(
            Effect.mapError((failure) =>
              foreignFailure(failure.cause ?? failure)
            ),
            Effect.flatMap((bytes) => parseModule(utf8.decode(bytes), id)),
            (operation) => moduleSlots.withPermit(operation)
          )
        ),
      {
        // Why: Bound retained syntax trees. An interrupted write must not poison the next transform.
        capacity: 256,
        timeToLive: (exit) =>
          Exit.isSuccess(exit) ? Duration.infinity : Duration.zero,
      }
    )
  );

  const lower = Effect.fnUntraced(function* lower(
    code: string,
    id: string,
    resolve: ResolveModule
  ) {
    const cleanId = id.split("?")[0] ?? id;
    const { ast, program } = yield* parseModule(code, cleanId);

    const candidates = yield* Effect.try({
      catch: foreignFailure,
      try: () => collectBuilderCalls(program),
    });

    if (candidates.length === 0) {
      return noTransform;
    }

    // Why: Different environments can resolve identical import specifiers to different modules.
    const resolutions = yield* Cache.make({
      capacity: 256,
      lookup: ({ source, importer }: Resolution) => resolve(source, importer),
    });

    const isFactory = createFactoryResolver(
      (moduleId) => Cache.get(modules, moduleId),
      (source, importer) =>
        Cache.get(resolutions, new Resolution({ source, importer }))
    );

    // Why: Finish binding analysis before mutating paths shared by nested builder calls.
    const effectCalls = yield* Effect.filter(
      candidates,
      (candidate) => {
        const callee = candidate.get("callee");

        return callee.isMemberExpression()
          ? isFactory(callee.get("object"), cleanId)
          : Effect.succeed(false);
      },
      { concurrency: compilerConcurrency }
    );

    const lowered = yield* Effect.try({
      catch: foreignFailure,
      try: () => lowerBuilderCalls(effectCalls, program, id),
    }).pipe(Effect.flatMap(Effect.fromResult));

    if (!lowered) {
      return noTransform;
    }

    const result = yield* Effect.try({
      catch: foreignFailure,
      try: babel.transformFromAstSync.bind(babel, ast, code, {
        // Invariant: Only the current input is mutated. Cached dependencies are read-only.
        cloneInputAst: false,
        babelrc: false,
        configFile: false,
        filename: cleanId,
        sourceFileName: cleanId,
        sourceMaps: true,
      }),
    });

    if (
      result?.code !== undefined &&
      result.code !== null &&
      result.code.length > 0
    ) {
      const { map } = result;

      return { code: result.code, map: map ? viteSourceMap(map) : null };
    }

    return noTransform;
  });

  return {
    buildStart() {
      Effect.runSync(Cache.invalidateAll(modules));
    },
    enforce: "pre",
    name: "@rc312/tss-effect-serverfn",
    transform(
      this: CompilerContext,
      code: string,
      id: string
    ): Promise<Effect.Success<ReturnType<typeof lower>>> | null {
      if (
        !/\.[cm]?[jt]sx?(?:\?|$)/u.test(id) ||
        !/(?:validator|handler)/u.test(code)
      ) {
        return null;
      }

      return Effect.runPromise(
        lower(code, id, (source, importer) =>
          Effect.tryPromise({
            catch: foreignFailure,
            try: this.resolve.bind(this, source, importer, { skipSelf: true }),
          }).pipe(Effect.map((resolved) => resolved?.id))
        ).pipe(Effect.result)
      ).then(Result.getOrThrowWith(unwrapFailure));
    },
    watchChange() {
      Effect.runSync(Cache.invalidateAll(modules));
    },
  } satisfies Plugin;
};
