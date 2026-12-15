export type LaunchOperation = "run" | "schedule";

export function confirmsRetry(text: string, operation: LaunchOperation): boolean {
    try {
        const response = JSON.parse(text);
        const info = response?.operations?.[operation];
        return response?.protocolVersion === 1 && info?.allowed === true &&
            info.ready === true && info.idempotency_key === true;
    } catch {
        return false;
    }
}
