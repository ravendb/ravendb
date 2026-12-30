import { queryOptions } from "@tanstack/react-query";
import type { ServerApi } from "@/api/generated/server-api";
import { MS_IN } from "@/lib/time";

const baseKey = "apps";

const CDC_ERRORS_POLL_INTERVAL_MS = 5 * MS_IN.second;

// Partial key covering every app's connection strings list, so mutations on the
// (server-wide) connection strings can invalidate all of them at once.
export const APP_AI_CONNECTION_STRINGS_KEY = [baseKey, "aiConnectionStringsList"] as const;

export function createAppsQueries(api: ServerApi["apps"]) {
    return {
        detail: (slug: string) =>
            queryOptions({
                queryKey: [baseKey, "detail", slug],
                queryFn: () => api.detail(slug),
            }),
        list: () =>
            queryOptions({
                queryKey: [baseKey, "list"],
                queryFn: () => api.list(),
            }),
        cdcGet: (slug: string) =>
            queryOptions({
                queryKey: [baseKey, "cdcGet", slug],
                queryFn: () => api.cdcGet(slug),
            }),
        cdcErrors: (slug: string) =>
            queryOptions({
                queryKey: [baseKey, "cdcErrors", slug],
                queryFn: () => api.cdcErrors(slug),
                // Errors must always reflect the current server state, so never serve them from cache.
                staleTime: 0,
                gcTime: 0,
                // Data sync fails on its own schedule, often seconds after the view watching it
                // opened, so a single fetch would leave the operator reading a stale zero.
                refetchInterval: CDC_ERRORS_POLL_INTERVAL_MS,
            }),
        aiConnectionStringsList: (slug: string) =>
            queryOptions({
                queryKey: [...APP_AI_CONNECTION_STRINGS_KEY, slug],
                queryFn: () => api.aiConnectionStringsList(slug),
            }),
    };
}

export type AppsQueries = ReturnType<typeof createAppsQueries>;
