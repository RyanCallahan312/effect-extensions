// gosnowflake formats Float64 binds with 32-bit precision. Send finite values
// that do not fit Int64 as decimal text, and cast at compiled placeholders.
export const bindNumberAsText = (value: number) =>
  Number.isFinite(value) &&
  (!Number.isInteger(value) || value < -(2 ** 63) || value >= 2 ** 63);
