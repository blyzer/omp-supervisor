export interface AgentSource {
    kind: "agent";
    from: string;
    route?: string;
    name?: string;
    title?: string;
}
export interface HubResponse {
    error?: string;
    code?: string;
    agent_id?: string;
    agent_token?: string;
    heartbeat_interval_seconds?: number;
    deliveries?: Array<{ id: string; text: string; mode?: string; source?: AgentSource }>;
}
export type HubError = Error & { status?: number; code?: string; retryAfterMs?: number };
export interface FeedMethods {
    pump(signal?: AbortSignal): Promise<void>;
    drained(): boolean;
    readTranscript(fromByte: number): Promise<{ text: string; newSize: number; reset?: boolean; error?: string }>;
    view(): string[];
}

export interface LaunchRequest {
    cwd?: string;
    model?: string;
    thinking?: string;
    max_time?: string;
    session_id?: string;
    parent_session_id?: string;
    tools?: string;
    max_cost?: string;
    continue?: boolean;
    yolo?: boolean;
    config?: Record<string, unknown>;
}

// Only the OMP hooks this standalone extension needs at registration time.
export interface SupervisorHost {
    typebox: { Type: { Object(properties: Record<string, unknown>): unknown; String(): unknown } };
    pi?: { settings?: { getGlobalSettings?(): { supervisor?: { features?: Record<string, string> } } } };
    getAllTools?(): CatalogTool[];
    getActiveTools?(): string[];
    getSessionName?(): string;
    on(event: string, handler: (event: any, context: any) => unknown): void;
    registerTool(tool: { name: string }): void;
    registerCommand(name: string, command: {
        description: string;
        getArgumentCompletions: (prefix: string) => unknown;
        handler: (args: string, context: any) => Promise<void>;
    }): void;
    sendMessage(message: object, options?: object): void;
    sendUserMessage(text: string, options?: object): unknown;
    logger?: { warn?(message: string, ...args: unknown[]): void };
}

export interface CatalogTool {
    name: string;
    sourceInfo?: { source: string };
    parameters?: { properties?: Record<string, {enum?: unknown[]}> };
}
