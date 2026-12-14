import { existsSync, readFileSync, writeFileSync } from "node:fs";

const check = process.argv.includes("--check");
const artifacts = [
    ["supervisor-agent.js", "extensions/supervisor-agent.js"],
    ["supervisor-agent.js", "src/client/supervisor-agent.extension.js"],
    ["omp-supervisor-agent.mjs", "src/client/omp-supervisor-agent.mjs"],
    ["omp-rpc-host.mjs", "src/client/omp-rpc-host.mjs"],
];

for (const [name, target] of artifacts) {
    const source = readFileSync("dist-client/" + name, "utf8");
    const message = "// Generated from plugins/supervisor/client by npm run build:client.\n";
    const offset = source.startsWith("#!") ? source.indexOf("\n") + 1 : 0;
    const output = source.slice(0, offset) + message + source.slice(offset);
    if (check) {
        if (!existsSync(target) || readFileSync(target, "utf8").replaceAll("\r\n", "\n") !== output) {
            console.error(target + " is stale. Run npm run build:client.");
            process.exitCode = 1;
        }
    } else {
        writeFileSync(target, output, { mode: offset ? 0o755 : 0o644 });
    }
}
