import {
  Effect,
  Option,
  Predicate,
  Schema,
  SchemaGetter,
  SchemaIssue,
} from "effect";

import type { SnowflakeColumn, SnowflakeField } from "../values.ts";
import { maxVectorDimension } from "./vector.ts";

const FieldProperties = {
  byteLength: Schema.optionalKey(Schema.NullOr(Schema.Int)),
  extTypeName: Schema.optionalKey(Schema.NullOr(Schema.String)),
  length: Schema.optionalKey(Schema.NullOr(Schema.Int)),
  nullable: Schema.optionalKey(Schema.Boolean),
  precision: Schema.optionalKey(Schema.NullOr(Schema.Int)),
  scale: Schema.optionalKey(Schema.NullOr(Schema.Int)),
  type: Schema.String,
  vectorDimension: Schema.optionalKey(Schema.NullOr(Schema.Int)),
};

const Field = Schema.Struct({
  ...FieldProperties,
  fields: Schema.optionalKey(Schema.Unknown),
  name: Schema.optionalKey(Schema.NullOr(Schema.String)),
});

type VectorMetadata = Pick<SnowflakeField, "type" | "vectorDimension"> & {
  readonly fields?: readonly Pick<SnowflakeField, "type">[] | null;
};

const vectorElementType = ({
  fields,
}: VectorMetadata): "INT" | "FLOAT" | undefined => {
  const field = fields?.[0];

  if (fields?.length !== 1 || field === undefined) {
    return;
  }

  const element = field.type.toUpperCase();

  if (element === "FIXED" || element === "INT") {
    return "INT";
  }

  if (element === "REAL" || element === "FLOAT") {
    return "FLOAT";
  }
};

const isVector = (field: VectorMetadata) =>
  field.type.toUpperCase() === "VECTOR";

const validMetadata = (field: VectorMetadata) =>
  !isVector(field) ||
  ((Predicate.isNullish(field.vectorDimension) ||
    (field.vectorDimension >= 1 &&
      field.vectorDimension <= maxVectorDimension)) &&
    (Predicate.isNullish(field.fields) ||
      vectorElementType(field) !== undefined));

type MutableField = Omit<SnowflakeField, "fields" | "vectorElementType"> & {
  fields?: SnowflakeField[];
  vectorElementType?: "INT" | "FLOAT";
};

// Bound per-column metadata work without imposing a depth limit or using the
// call stack. This comfortably exceeds Snowflake's documented 1,000 sub-columns.
const maxChildFields = 16_384;
const decodeField = Schema.decodeUnknownOption(Field);

const constructFields = (input: readonly unknown[]) => {
  const result: SnowflakeField[] = [];

  const pending: {
    readonly input: readonly unknown[];
    readonly output: SnowflakeField[];
  }[] = [{ input, output: result }];

  const constructed: MutableField[] = [];
  let remaining = maxChildFields;

  for (let next = pending.pop(); next !== undefined; next = pending.pop()) {
    remaining -= next.input.length;

    if (remaining < 0) {
      return;
    }

    for (const raw of next.input) {
      const decoded = decodeField(raw);

      if (Option.isNone(decoded)) {
        return;
      }

      const { fields, vectorDimension, ...scalars } = decoded.value;

      const target: MutableField = {
        ...scalars,
        ...(isVector(scalars) &&
          !Predicate.isNullish(vectorDimension) && { vectorDimension }),
      };

      if (!Predicate.isNullish(fields)) {
        if (!Array.isArray(fields)) {
          return;
        }

        target.fields = [];
        pending.push({ input: fields, output: target.fields });
      }

      next.output.push(target);
      constructed.push(target);
    }
  }

  // Each list is now filled. Finalize from child to parent so derived VECTOR
  // metadata and every frozen subtree are ready before the parent is exposed.
  for (
    let field = constructed.pop();
    field !== undefined;
    field = constructed.pop()
  ) {
    if (!validMetadata(field)) {
      return;
    }

    if (isVector(field)) {
      const element = vectorElementType(field);

      if (element !== undefined) {
        field.vectorElementType = element;
      }
    }

    Object.freeze(field.fields);
    Object.freeze(field);
  }

  return Object.freeze(result);
};

// The transformation constructs these frozen arrays from validated shallow
// descriptors, keeping Schema recursion out of the wire boundary.
const ConstructedFields = Schema.declare<readonly SnowflakeField[]>(
  (value): value is readonly SnowflakeField[] =>
    Array.isArray(value) && Object.isFrozen(value)
);

const ChildFields = Schema.Unknown.pipe(
  Schema.decodeTo(ConstructedFields, {
    decode: SchemaGetter.transformEffect((input) => {
      const fields = Array.isArray(input) ? constructFields(input) : undefined;

      return fields === undefined
        ? Effect.fail(
            new SchemaIssue.InvalidValue({
              message: "Invalid Snowflake child fields",
            })
          )
        : Effect.succeed(fields);
    }),
    encode: SchemaGetter.transform((fields) => fields),
  })
);

export const ResultColumn = Schema.Struct({
  ...FieldProperties,
  fields: Schema.optionalKey(Schema.NullOr(ChildFields)),
  name: Schema.String,
}).check(Schema.makeFilter(validMetadata));

export const resultColumn = (
  raw: typeof ResultColumn.Type
): SnowflakeColumn => {
  const { fields, vectorDimension, ...column } = raw;
  const vector = isVector(raw);
  const element = vector ? vectorElementType(raw) : undefined;

  return {
    ...column,
    ...(fields && { fields }),
    ...(vector && !Predicate.isNullish(vectorDimension) && { vectorDimension }),
    ...(element !== undefined && { vectorElementType: element }),
  };
};
