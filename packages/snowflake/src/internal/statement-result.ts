import { Predicate } from "effect";

import type { SnowflakeValue } from "../values.ts";

// Connector wire statement type IDs used by Snowflake's Go driver.
export const SelectStatement = 0x10_00;

export const isDmlStatement = (statementTypeId: number | undefined) =>
  statementTypeId !== undefined &&
  statementTypeId >= 0x30_00 &&
  statementTypeId <= 0x35_00;

export const isCommandStatus = (statementTypeId: number | undefined) =>
  statementTypeId !== undefined &&
  (statementTypeId === 0x43_00 ||
    (statementTypeId >= 0x50_00 && statementTypeId < 0x70_00));

const countLabel =
  /^number of rows (?:inserted(?: into .+)?|updated|deleted)$/iu;

const exactCount = (value: SnowflakeValue) => {
  if (Predicate.isBigInt(value) && value >= 0n) {
    return value;
  }

  if (Predicate.isString(value) && /^\d{1,38}$/u.test(value)) {
    return BigInt(value);
  }
};

export const affectedRows = (
  statementTypeId: number | undefined,
  names: readonly string[],
  numRows: number,
  cell: (column: number) => SnowflakeValue
) => {
  if (!isDmlStatement(statementTypeId) || numRows !== 1) {
    return;
  }

  let total: bigint | undefined;
  const seen = new Set<string>();

  for (const [column, name] of names.entries()) {
    if (!countLabel.test(name)) {
      continue;
    }

    const normalized = name.toLowerCase();
    const count = exactCount(cell(column));

    if (count === undefined || seen.has(normalized)) {
      return;
    }

    seen.add(normalized);
    total = (total ?? 0n) + count;
  }

  return total;
};
