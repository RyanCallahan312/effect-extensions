import { quoteIdentifierPath } from "@rc312/snowflake/sql";
import { CasingCache } from "drizzle-orm/casing";
import { fillPlaceholders, sql } from "drizzle-orm/sql";

const casing = new CasingCache();
const table = sql.identifier("ADAPTER_ITEMS");
const missingTable = sql.identifier("MISSING_ADAPTER_TABLE");
const id = sql.identifier("ID");
const note = sql.identifier("NOTE");
const left = sql.identifier("a");
const right = sql.identifier("b");
const alias = sql.identifier("value");
const idBind = sql.placeholder("id");
const noteBind = sql.placeholder("note");

/** @type {Record<string, { query: import("drizzle-orm/sql").SQL, keys: readonly string[] }>} */
const statements = {
  insert: {
    keys: ["id", "note"],
    query: sql`INSERT INTO ${table} (${id}, ${note}) VALUES (${idBind}, ${noteBind})`,
  },
  invalid: {
    keys: ["note"],
    query: sql`INSERT INTO ${missingTable} (${note}) VALUES (${noteBind})`,
  },
  remove: {
    keys: ["id"],
    query: sql`DELETE FROM ${table} WHERE ${id} = ${idBind}`,
  },
  select: {
    keys: ["id"],
    query: sql`SELECT ${id}, ${note} FROM ${table} WHERE ${id} = ${idBind}`,
  },
  selectJoin: {
    keys: ["id", "note"],
    query: sql`SELECT ${left}.${id} AS ${alias}, ${right}.${note} AS ${alias} FROM ${table} AS ${left} JOIN ${table} AS ${right} ON ${left}.${id} = ${right}.${id} WHERE ${left}.${id} = ${idBind} AND ${right}.${note} = ${noteBind}`,
  },
  update: {
    keys: ["note", "id"],
    query: sql`UPDATE ${table} SET ${note} = ${noteBind} WHERE ${id} = ${idBind}`,
  },
};

/** @typedef {import("@rc312/snowflake/values").SnowflakeBinding} Binding */

/**
 * @param {readonly unknown[]} params Values resolved from Drizzle placeholders.
 * @param {readonly Binding[]} bindings Driver bindings supplied to the statement.
 * @returns {params is readonly Binding[]} Whether the values and their order match.
 */
const preservesBindings = (params, bindings) =>
  params.length === bindings.length &&
  params.every((value, index) => Object.is(value, bindings[index]));

/** @param {string} operation Fixture statement to compile.
 * @param {readonly Binding[]} bindings Values in statement order.
 */
export const compileDrizzleQuery = (operation, bindings) => {
  const statement = statements[operation];

  if (!statement || statement.keys.length !== bindings.length) {
    throw new Error("Snowflake fixture statement or bind count is invalid");
  }

  const compiled = statement.query.toQuery({
    casing,
    escapeName: (name) => quoteIdentifierPath(name),
    escapeParam: () => "?",
    escapeString: () => {
      throw new Error("Snowflake fixture requires bound values");
    },
  });

  const named = Object.fromEntries(
    statement.keys.map((key, index) => [key, bindings[index]])
  );

  const params = fillPlaceholders(compiled.params, named);

  if (!preservesBindings(params, bindings)) {
    throw new Error("Drizzle changed the fixture bind values or their order");
  }

  return { params, sql: compiled.sql };
};
