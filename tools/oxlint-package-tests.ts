import { isNumber, isString } from "effect/Predicate";
import type { RuleTester } from "oxlint/plugins-dev";

type Rule = Parameters<RuleTester["run"]>[1];

type Visitor = ReturnType<NonNullable<Rule["create"]>>;

type Call = Parameters<NonNullable<Visitor["CallExpression"]>>[0];

type AstNode = Call["parent"];

const keyName = (key: AstNode, computed = false) => {
  if (key.type === "Identifier" && !computed) {
    return key.name;
  }

  if (key.type === "Literal" && isString(key.value)) {
    return key.value;
  }

  if (key.type === "TemplateLiteral" && key.expressions.length === 0) {
    return key.quasis[0]?.value.cooked;
  }

  return null;
};

type Context = Parameters<NonNullable<Rule["create"]>>[0];

type Identifier = Extract<AstNode, { type: "Identifier" }>;

const definition = (context: Context, node: Identifier) => {
  let scope: ReturnType<Context["sourceCode"]["getScope"]> | null =
    context.sourceCode.getScope(node);

  while (scope && !scope.set.has(node.name)) {
    scope = scope.upper;
  }

  return scope?.set.get(node.name)?.defs[0];
};

const unwrap = (node: AstNode): AstNode =>
  node.type === "TSAsExpression" ||
  node.type === "TSSatisfiesExpression" ||
  node.type === "TSNonNullExpression" ||
  node.type === "ParenthesizedExpression" ||
  node.type === "ChainExpression"
    ? unwrap(node.expression)
    : node;

const initializer = (binding: ReturnType<typeof definition>) =>
  binding?.parent?.type === "VariableDeclaration" &&
  binding.parent.kind === "const" &&
  binding.node.type === "VariableDeclarator"
    ? binding.node.init
    : null;

const valueOf = (
  context: Context,
  input: AstNode | undefined,
  seen = new Set<AstNode>()
): AstNode | undefined => {
  if (!input || seen.has(input)) {
    return undefined;
  }

  const node = unwrap(input);

  if (node.type !== "Identifier") {
    return node;
  }

  const binding = definition(context, node);
  seen.add(input);

  return binding?.name.parent.type === "VariableDeclarator"
    ? valueOf(context, initializer(binding) ?? undefined, seen)
    : node;
};

const namespaces = new Map([
  ["effect", "@root"],
  ["@effect/platform-bun", "@root"],
  ["vitest", "@root"],
  ["@effect/vitest", "@root"],
  ["bun:test", "bunTest"],
  ["bun", "Bun"],
  ["process", "process"],
  ["module", "module"],
  ["fast-check", "fc"],
  ["timers", "timers"],
  ["timers/promises", "timers"],
  ["perf_hooks", "@root"],
]);

const namespace = (source: string) => {
  if (
    /^(?:#schema-coverage|@[^/]+\/testing(?:\/schema-coverage)?)$/u.test(source)
  ) {
    return "coverage";
  }

  if (/^(?:effect|@effect\/platform-bun)\/\w+$/u.test(source)) {
    return source.split("/").at(-1) ?? "";
  }

  return namespaces.get(source.replace(/^node:/u, "")) ?? "";
};

const member = (base: string, name: string | null | undefined) => {
  if (!base || !isString(name)) {
    return "";
  }

  if (base === "bunTest" && (name === "vi" || name === "jest")) {
    return "vi";
  }

  if (base === "@root" || base === "globalThis") {
    return name === "vitest" ? "vi" : name;
  }

  return name === "default" ? base : `${base}.${name}`;
};

const origin = (
  context: Context,
  input: AstNode,
  seen = new Set<AstNode>()
): string => {
  const node = valueOf(context, input, seen);

  if (!node) {
    return "";
  }

  seen.add(node);
  const path = (child: AstNode) => origin(context, child, seen);

  if (node.type === "MemberExpression") {
    return member(path(node.object), keyName(node.property, node.computed));
  }

  if (node.type === "MetaProperty") {
    return `${node.meta.name}.${node.property.name}`;
  }

  if (
    node.type === "CallExpression" &&
    path(node.callee) === "ManagedRuntime.make"
  ) {
    return "runtime";
  }

  if (node.type !== "Identifier") {
    return "";
  }

  const binding = definition(context, node);

  if (!binding) {
    return node.name;
  }

  const { node: spec, parent } = binding;

  if (parent?.type === "ImportDeclaration" && parent.importKind !== "type") {
    const base = namespace(parent.source.value);

    return spec.type === "ImportSpecifier"
      ? member(base, keyName(spec.imported))
      : base;
  }

  const init = initializer(binding);
  const field = binding.name.parent;

  return init &&
    field.type === "Property" &&
    spec.type === "VariableDeclarator" &&
    field.parent === spec.id
    ? member(path(init), keyName(field.key, field.computed))
    : "";
};

// Why: check the reference itself so passing a runner or mock as an argument is also covered.
const forbidden = (
  pattern: RegExp,
  message: string,
  extra?: (context: Context) => Visitor
): Rule => ({
  create(context) {
    const check = (node: AstNode, name: string) => {
      if (pattern.test(name)) {
        context.report({ node, message: `${message} (${name}).` });
      }
    };

    return {
      ImportSpecifier(node) {
        if (node.importKind !== "type") {
          check(node, origin(context, node.local));
        }
      },
      MemberExpression(node) {
        check(node, origin(context, node));
      },
      Property(node) {
        if (
          node.parent.type === "ObjectPattern" &&
          node.value.type === "Identifier"
        ) {
          check(node, origin(context, node.value));
        }
      },
      ...extra?.(context),
    };
  },
});

const restrictedImport = forbidden(
  /^(?:process\.getBuiltinModule|module\.createRequire)$/u,
  "Use static imports instead of runtime loaders",
  (context) => ({
    ImportExpression(node) {
      const source =
        /(?:^|[\\/])(?:apps|packages)[\\/][^\\/]+[\\/]src[\\/]/u.test(
          context.filename
        );

      const input = unwrap(node.source);
      const name = keyName(input, true)?.replace(/(?!^)[?#].*$/u, "");

      const restricted = source
        ? /^(?:bun|bun:test|@[^/]+\/testing|vitest|@effect\/vitest|@tanstack\/oracles|fast-check)(?:\/|$)/u
        : /^(?:bun:test|bun|(?:node:)?(?:process|module|timers)|vitest|@effect\/(?:vitest|platform-bun)|effect\/(?:Effect|ManagedRuntime|Runtime|Arbitrary)|#schema-coverage|@[^/]+\/testing|fast-check)(?:\/|$)|^effect$/u;

      if (
        !isString(name) ||
        restricted.test(name) ||
        (!source &&
          /(?:^|[\\/])vitest[^\\/]*\.config(?:\.[^\\/]+)?$/u.test(name)) ||
        (!source &&
          !context.filename.endsWith(".oracle.ts") &&
          /\.oracle(?:\.[cm]?[jt]sx?)?$/u.test(name))
      ) {
        context.report({
          node,
          message: "Use a literal dynamic import of an allowed dependency.",
        });
      }
    },
  })
);

const noFlakyTest = forbidden(
  /^(?:(?:it\.|test\.)?flakyTest|Date\.now|performance\.now|process\.hrtime|Bun\.(?:sleep|sleepSync|nanoseconds)|timers\.set(?:Timeout|Interval|Immediate))$/u,
  "Use deterministic tests and Effect's test clock",
  (context) => ({
    CallExpression(node) {
      if (
        /^(?:Date|setTimeout|setInterval|setImmediate|requestAnimationFrame)$/u.test(
          origin(context, node.callee)
        )
      ) {
        context.report({
          node,
          message: "Use Clock or Effect.sleep in tests.",
        });
      }
    },
    NewExpression(node) {
      if (!node.arguments.length && origin(context, node.callee) === "Date") {
        context.report({ node, message: "Use Clock instead of new Date()." });
      }
    },
  })
);

const scope = /^(?:Effect\.)?scoped(?:With)?$/u;

const scopedTest =
  /^(?:(?:it|test)\.)?(?:effect|live|scoped|scopedLive)(?:\.|$)/u;

const noRedundantScope: Rule = {
  create(context) {
    const check = (node: AstNode | undefined): void => {
      if (node?.type !== "CallExpression") {
        return;
      }

      const target = unwrap(node.callee);
      const name = origin(context, target);

      const method =
        target.type === "MemberExpression" &&
        keyName(target.property, target.computed) === "pipe";

      const pipe = method || name === "pipe" || name === "Function.pipe";

      if (
        scope.test(name) ||
        (pipe && node.arguments.some((arg) => scope.test(origin(context, arg))))
      ) {
        context.report({
          node,
          message: "The test runner already provides a scope.",
        });
      } else if (pipe) {
        const first = method ? target.object : node.arguments[0];
        check(first && unwrap(first));
      }
    };

    return {
      CallExpression(node) {
        if (!scopedTest.test(origin(context, node.callee))) {
          return;
        }

        for (const arg of node.arguments.slice(1)) {
          const fn = valueOf(context, arg);

          if (
            fn?.type === "ArrowFunctionExpression" ||
            fn?.type === "FunctionExpression"
          ) {
            const { body } = fn;

            if (body?.type === "BlockStatement") {
              for (const statement of body.body) {
                if (statement.type === "ReturnStatement") {
                  check(valueOf(context, statement.argument ?? undefined));
                }
              }
            } else {
              check(valueOf(context, body ?? undefined));
            }
          }
        }
      },
    };
  },
};

const literalSeed = (options: AstNode) =>
  (options.type === "Literal" &&
    (isNumber(options.value) || isString(options.value))) ||
  (options.type === "TemplateLiteral" && options.expressions.length === 0) ||
  (options.type === "UnaryExpression" &&
    options.operator === "-" &&
    options.argument.type === "Literal" &&
    isNumber(options.argument.value));

const option = (context: Context, input: AstNode | undefined, name: string) => {
  const obj = valueOf(context, input);

  const properties = obj?.type === "ObjectExpression" ? obj.properties : [];

  const field = properties.findLast(
    (entry) =>
      entry.type === "SpreadElement" ||
      (keyName(entry.key, entry.computed) ?? name) === name
  );

  return field?.type === "Property" &&
    keyName(field.key, field.computed) === name
    ? field.value
    : undefined;
};

const property =
  /^(?:(?:it|test)\.)?(?:(?:effect|live|scoped|scopedLive)\.)?prop$/u;

const seedOptions = new Map([
  ["coverage.checkProperty", 2],
  ["checkProperty", 2],
  ["Arbitrary.checkEffect", 2],
  ["Arbitrary.sampleEffect", 1],
  ["fc.assert", 1],
]);

const requirePropertySeed: Rule = {
  create(context) {
    return {
      CallExpression(node) {
        const name = origin(context, node.callee);
        const index = property.test(name) ? 3 : seedOptions.get(name);

        if (index === undefined) {
          return;
        }

        const input = node.arguments[index];

        const options =
          index === 3 ? option(context, input, "arbitrary") : input;

        const seed = valueOf(context, option(context, options, "seed"));

        if (!seed || !literalSeed(seed)) {
          context.report({
            node,
            message:
              index === 3
                ? "Pass a static { arbitrary: { seed } } as the fourth argument."
                : "Pass a static { seed } option.",
          });
        }
      },
    };
  },
};

interface Plugin {
  meta: { name: string };
  rules: Record<string, Rule>;
}

const plugin: Plugin = {
  meta: { name: "package-tests" },
  rules: {
    "no-effect-diagnostics-comment": {
      create(context) {
        return {
          Program() {
            for (const comment of context.sourceCode.getAllComments()) {
              if (/@effect-diagnostics/iu.test(comment.value)) {
                context.report({
                  node: comment,
                  message: "Do not suppress Effect diagnostics.",
                });
              }
            }
          },
        };
      },
    },
    "no-bun-env": forbidden(
      /^(?:process|Bun|import\.meta)\.env$/u,
      "Use injected configuration instead of the raw environment"
    ),
    "no-restricted-dynamic-import": restrictedImport,
    "no-flaky-test": noFlakyTest,
    "no-manual-runner": forbidden(
      /^(?:(?:(?:Effect|runtime|ManagedRuntime)\.)?run(?:Promise|Sync|Fork|Callback)(?:Exit)?(?:With)?|Runtime\.makeRunMain|BunRuntime\.runMain)$/u,
      "Return the Effect to it.effect"
    ),
    "no-redundant-scope": noRedundantScope,
    "no-vitest-patching": forbidden(
      /^(?:vi\.(?:fn|hoisted|(?:doUnmock|doMock|unmock|mock|spyOn|stub|unstub|advanceTimers|runAll|runOnly|useFakeTimers|useRealTimers|setSystemTime|setTimerTickMode|setConfig|resetModules|importActual|importMock|waitFor|waitUntil)\w*)|bunTest\.(?:mock|spyOn))$/u,
      "Inject test dependencies instead of patching"
    ),
    "require-property-seed": requirePropertySeed,
  },
};

export default plugin;
