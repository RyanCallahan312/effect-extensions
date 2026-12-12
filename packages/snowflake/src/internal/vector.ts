/** Maximum dimension of a Snowflake VECTOR, independent of the result encoding. */
export const maxVectorDimension = 4096;

export const decodeVector = (
  cell: string,
  dimension?: number | null,
  elementType?: "INT" | "FLOAT"
): readonly number[] | undefined => {
  let parsed: unknown;

  try {
    parsed = JSON.parse(cell);
  } catch {
    return;
  }

  if (
    !Array.isArray(parsed) ||
    parsed.length === 0 ||
    parsed.length > maxVectorDimension ||
    (dimension !== undefined &&
      dimension !== null &&
      parsed.length !== dimension)
  ) {
    return;
  }

  const valid = parsed.every((value): value is number => {
    if (!Number.isFinite(value)) {
      return false;
    }

    if (elementType === "INT") {
      return (
        Number.isInteger(value) &&
        value >= -2_147_483_648 &&
        value <= 2_147_483_647
      );
    }

    // Check the FLOAT range while retaining the server's JSON numeric value.
    return elementType !== "FLOAT" || Number.isFinite(Math.fround(value));
  });

  return valid ? parsed : undefined;
};
