export const structuredSql =
  "SELECT ARRAY_VALUE, OBJECT_VALUE, MAP_VALUE FROM FIXTURE_NATIVE_STRUCTURED";

// Return entries explicitly so the browser test runner can serialize JS Maps.
export const inspectStructuredRows = (rows) =>
  rows.map(([array, object, map]) => [
    array,
    object === null
      ? null
      : [
          Object.getPrototypeOf(object) === Object.prototype,
          Object.entries(object),
        ],
    map === null ? null : [...Map.prototype.entries.call(map)],
  ]);

export const expectedStructuredRows = [
  [
    ["9007199254740993.1250", null, "-0.0010"],
    [
      true,
      [
        ['Quoted "Label"', ["1.2500", null]],
        ["SIGNED", -9_007_199_254_740_993n],
        ["__proto__", "safe data"],
      ],
    ],
    [
      ["雪", 9_007_199_254_740_993n],
      ["__proto__", null],
      [" spaced ", -42n],
    ],
  ],
  [
    [],
    [
      true,
      [
        ['Quoted "Label"', []],
        ["SIGNED", 0n],
        ["__proto__", null],
      ],
    ],
    [],
  ],
  [null, null, null],
];
