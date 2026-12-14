import { execFileSync } from "node:child_process";
import { mkdirSync } from "node:fs";
import { homedir } from "node:os";
import { join } from "node:path";

const bin = join(homedir(), ".omp", "supervisor", "bin");
const os = process.platform === "win32" ? "windows" : process.platform;
const arch = process.arch === "x64" ? "amd64" : process.arch;
const target = join(bin, `blyzer-local-supervisor-${os}-${arch}${os === "windows" ? ".exe" : ""}`);
mkdirSync(bin, { recursive: true });
execFileSync("go", ["build", "-o", target, "."], {
    cwd: "src", stdio: "inherit", env: { ...process.env, GOOS: os, GOARCH: arch }
});
console.log("Installed local hub at", target);
