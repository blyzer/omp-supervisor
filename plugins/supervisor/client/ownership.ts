import type { CatalogTool } from "./contracts.js";

export type Feature = "remote" | "cron";

export interface Decision { label: string; register?: string }

export function selectTool(name: Feature, mode: unknown, catalog: CatalogTool[], active?: string[]): Decision {
    if (mode === "disabled") return { label: "plugin disabled" };
    if (mode !== "auto" && mode !== "native" && mode !== "supervisor")
        return { label: "invalid feature setting" };
    const existing = catalog.find(tool => tool.name === name);
    const native = existing?.sourceInfo?.source === "builtin";
    const unavailable = existing && active && !active.includes(name);
    const field = name === "remote" ? "op" : "action";
    const properties = existing?.parameters?.properties;
    const values = properties?.[field]?.enum;
    const mismatch = properties && (!properties[field] ||
        (Array.isArray(values) && !values.includes(name === "remote" ? "spawn" : "create")));
    if (mode === "native" && (!native || unavailable || mismatch))
        return { label: "compatible active native tool required" };
    if (existing && mode !== "supervisor") {
        const owner = native ? "native " + name + " tool" : "provided by host or another extension";
        const reason = unavailable ? "inactive" : mismatch ? "incompatible schema" : !properties ? "schema unknown" : "";
        return { label: reason ? owner + " (" + reason + ")" : owner };
    }
    const register = existing ? "supervisor_" + name : name;
    if (catalog.some(t => t.name === register)) return { label: register + " already in use" };
    return { register, label: "registered by this plugin as " + register };
}
