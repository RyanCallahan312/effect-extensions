---
"@rc312/effect-snowflake": minor
---

Make the Node ADBC driver manager an optional peer. Applications using the standard Snowflake layers should add `@apache-arrow/adbc-driver-manager@~0.24.0` as a runtime dependency. Applications providing their own `AdbcDriver` can omit the native manager. Use `AdbcDriver.layerFromModule` to compose an application-supplied ADBC module loader.
