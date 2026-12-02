import type * as DriverManager from "@apache-arrow/adbc-driver-manager";

import { layerFromModule } from "./adbc-driver.ts";

/**
 * Load the optional Node driver manager when the client opens a database.
 * @since 0.1.0
 */
export const layer = layerFromModule(
  (): Promise<typeof DriverManager> =>
    import(import.meta.resolve("@apache-arrow/adbc-driver-manager"))
);
