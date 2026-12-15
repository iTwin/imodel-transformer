/*---------------------------------------------------------------------------------------------
 * Copyright (c) Bentley Systems, Incorporated. All rights reserved.
 * See LICENSE.md in the project root for license terms and full copyright notice.
 *--------------------------------------------------------------------------------------------*/

// Replaces the quick harness's TransformerProvenance module: the 1.x arm reports the installed
// 1.2.0 package and core 4 runtime instead of a transformer built from a checkout.
import { createHash } from "node:crypto";
import * as fs from "node:fs";
import * as path from "node:path";

export interface TransformerProvenance {
  readonly coreBackendVersion: string;
  readonly contentHash: string;
  readonly entryPoint: string;
  readonly version: string;
}

function files(directory: string, relative = ""): string[] {
  return fs
    .readdirSync(path.join(directory, relative), { withFileTypes: true })
    .flatMap((entry) => {
      const entryRelative = path.join(relative, entry.name);
      return entry.isDirectory()
        ? files(directory, entryRelative)
        : [entryRelative];
    });
}

function packageVersion(packageName: string): string {
  return (
    JSON.parse(
      fs.readFileSync(require.resolve(`${packageName}/package.json`), "utf8")
    ) as { version: string }
  ).version;
}

export function resolveTransformerProvenance(
  _expectedRootDirectory: string
): TransformerProvenance {
  const entryPoint = fs.realpathSync(
    require.resolve("@itwin/imodel-transformer")
  );
  const buildDirectory = path.dirname(entryPoint);
  const hash = createHash("sha256");
  for (const relative of files(buildDirectory).sort()) {
    const contents = fs.readFileSync(path.join(buildDirectory, relative));
    hash.update(relative.replaceAll(path.sep, "/"));
    hash.update("\0");
    hash.update(String(contents.byteLength));
    hash.update("\0");
    hash.update(contents);
  }
  return {
    coreBackendVersion: packageVersion("@itwin/core-backend"),
    contentHash: hash.digest("hex"),
    entryPoint,
    version: packageVersion("@itwin/imodel-transformer"),
  };
}
