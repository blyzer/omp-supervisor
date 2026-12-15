import { existsSync, statSync } from "node:fs";
import path from "node:path";

export const version = "0.10.0";
export function binarySource(env: NodeJS.ProcessEnv, asset: string, binDir: string) {
    const configured = env.SUPERVISOR_BINARY?.trim();
    if (configured) {
        if (!path.isAbsolute(configured) || !statSync(configured).isFile())
            throw new Error("SUPERVISOR_BINARY must point to an absolute file path");
        return { target: configured };
    }
    const fork = path.join(binDir, "blyzer-local-" + asset);
    if (!env.SUPERVISOR_RELEASE_REPO && existsSync(fork)) return { target: fork };
    const repo = env.SUPERVISOR_RELEASE_REPO || "Xytronix/omp-supervisor";
    if (!/^[a-z0-9_-][a-z0-9_.-]*\/[a-z0-9_-][a-z0-9_.-]*$/i.test(repo))
        throw new Error("Expected SUPERVISOR_RELEASE_REPO=owner/repository");
    return {
        target: path.join(binDir, encodeURIComponent(repo) + "-" + version + "-" + asset),
        base: "https://github.com/" + repo + "/releases/download/v" + version
    };
}
