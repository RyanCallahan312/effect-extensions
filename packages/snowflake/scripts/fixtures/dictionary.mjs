export const dictionarySql = "SELECT D, N, B, L FROM FIXTURE_DICTIONARY";

// Convert binary cells to arrays for transport between a browser worker and Playwright.
export const dictionaryRowsForComparison = (rows) =>
  rows.map(([d, n, bytes, list]) => {
    if (bytes !== null && !(bytes instanceof Uint8Array)) {
      throw new TypeError("Expected dictionary BINARY cells to hold bytes");
    }

    return [d, n, bytes === null ? null : [...bytes], list];
  });

const id = 9_007_199_254_740_993n;
const bytes = [0, 255];
const nested = ["nested", null, null];

export const expectedDictionaryRows = [
  ["雪", id, bytes, nested],
  [null, -id, bytes, []],
  [null, null, null, null],
  ["replacement", id, bytes, nested],
  [null, -id, bytes, []],
  ["replacement", null, null, null],
  ["delta", id, bytes, nested],
  ["replacement", -id, bytes, []],
  [null, null, null, null],
];
