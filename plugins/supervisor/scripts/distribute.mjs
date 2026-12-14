import { existsSync, readFileSync, writeFileSync } from "node:fs";
import { build } from "esbuild";

const check = process.argv.includes("--check");
const clients = {
    "supervisor-agent.ts": ["extensions/supervisor-agent.js", "src/client/supervisor-agent.extension.js"],
    "omp-supervisor-agent.mts": ["src/client/omp-supervisor-agent.mjs"],
    "omp-rpc-host.mts": ["src/client/omp-rpc-host.mjs"],
};

// Compile every entry in memory before touching any distributed files.
const outputs = await Promise.all(Object.entries(clients).map(async ([entry, targets]) => {
    const { outputFiles } = await build({
        entryPoints: ["client/" + entry], bundle: true, platform: "node",
        target: "node18", format: "esm", write: false, charset: "utf8",
        banner: { js: "// Generated from plugins/supervisor/client by npm run build:client." },
    });
    return { targets, output: outputFiles[0].text };
}));
for (const { targets, output } of outputs) {
    for (const target of targets) {
        if (!check) {
            writeFileSync(target, output, { mode: output.startsWith("#!") ? 0o755 : 0o644 });
        } else if (!existsSync(target) || readFileSync(target, "utf8").replaceAll("\r\n", "\n") !== output) {
            console.error(target + " is stale. Run npm run build:client.");
            process.exitCode = 1;
        }
    }
}
