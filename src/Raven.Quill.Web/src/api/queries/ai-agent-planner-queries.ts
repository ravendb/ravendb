import { queryOptions } from "@tanstack/react-query";
import type { ServerApi } from "@/api/generated/server-api";

const baseKey = "aiAgentPlanner";

export function createAiAgentPlannerQueries(api: ServerApi["aiAgentPlanner"]) {
    return {
        collections: (slug: string) =>
            queryOptions({
                queryKey: [baseKey, "collections", slug],
                queryFn: () => api.collections(slug),
            }),
    };
}
