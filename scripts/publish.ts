/**
 * Publish every package to npm, dependencies first. Versions already on the
 * registry are skipped, so a run that stopped halfway can simply be re-run.
 *
 *   bun run release:npm              # build, then publish
 *   bun run release:npm --dry-run    # show what would be published
 *   bun run release:npm --otp 123456 # 2FA code, if your account asks for one
 */
import { readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";

interface Pkg {
  dir: string;
  name: string;
  version: string;
  deps: string[];
  private?: boolean;
}

const root = join(import.meta.dir, "..");
const args = process.argv.slice(2);
const dryRun = args.includes("--dry-run");
const otpIndex = args.indexOf("--otp");
const otp = otpIndex >= 0 ? args[otpIndex + 1] : undefined;

const pkgs = new Map<string, Pkg>();
for (const entry of readdirSync(join(root, "packages"))) {
  const dir = join(root, "packages", entry);
  const json = JSON.parse(readFileSync(join(dir, "package.json"), "utf8"));
  pkgs.set(json.name, {
    dir,
    name: json.name,
    version: json.version,
    private: json.private,
    deps: Object.keys({ ...json.dependencies, ...json.peerDependencies }),
  });
}

// Dependencies first: a package is published only after the packages it needs.
const order: Pkg[] = [];
const seen = new Set<string>();
const visit = (pkg: Pkg) => {
  if (seen.has(pkg.name)) return;
  seen.add(pkg.name);
  for (const dep of pkg.deps) {
    const internal = pkgs.get(dep);
    if (internal) visit(internal);
  }
  order.push(pkg);
};
for (const pkg of [...pkgs.values()].sort((a, b) => a.name.localeCompare(b.name))) visit(pkg);

const run = (cmd: string[], cwd = root) => {
  const result = Bun.spawnSync(cmd, { cwd, stdio: ["inherit", "inherit", "inherit"] });
  if (result.exitCode !== 0) {
    console.error(`\nfailed: ${cmd.join(" ")}`);
    process.exit(result.exitCode ?? 1);
  }
};

const published = async (pkg: Pkg) => {
  const res = await fetch(
    `https://registry.npmjs.org/${pkg.name.replace("/", "%2f")}/${pkg.version}`,
  );
  return res.ok;
};

run(["bun", "run", "build"]);

for (const pkg of order) {
  if (pkg.private) continue;
  if (await published(pkg)) {
    console.log(`= ${pkg.name}@${pkg.version} already on npm`);
    continue;
  }
  console.log(`\n> ${pkg.name}@${pkg.version}${dryRun ? " (dry run)" : ""}`);
  run(
    // A dry run packs the exact tarball (workspace:* resolved) without logging in.
    dryRun
      ? ["bun", "pm", "pack", "--dry-run", "--quiet"]
      : ["bun", "publish", "--access", "public", ...(otp ? ["--otp", otp] : [])],
    pkg.dir,
  );
}
console.log(dryRun ? "\ndry run complete - nothing was published" : "\nall packages are on npm");
