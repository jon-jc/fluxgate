// Fails when src/schema.ts no longer matches api/openapi.yaml, so the client's
// types cannot silently drift from the contract the services are held to.
import { execFileSync } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";

const root = path.dirname(path.dirname(fileURLToPath(import.meta.url)));
const dir = mkdtempSync(path.join(tmpdir(), "fluxgate-schema-"));
try {
  const fresh = path.join(dir, "schema.ts");
  execFileSync(process.execPath, [
    path.join(root, "node_modules", "openapi-typescript", "bin", "cli.js"),
    path.join(root, "..", "..", "api", "openapi.yaml"),
    "--output", fresh,
  ], { stdio: ["ignore", "ignore", "inherit"] });
  const normalize = (file: string) => readFileSync(file, "utf8").replaceAll("\r\n", "\n");
  if (normalize(fresh) !== normalize(path.join(root, "src", "schema.ts"))) {
    console.error("src/schema.ts is out of date with api/openapi.yaml: run `npm run generate` and commit the result.");
    process.exit(1);
  }
  console.log("src/schema.ts matches api/openapi.yaml");
} finally {
  rmSync(dir, { recursive: true, force: true });
}
