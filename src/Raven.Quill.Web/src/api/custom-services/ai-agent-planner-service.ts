import type { ApiClient } from "@/api/http-client";
import { streamNdjsonFrames } from "@/api/custom-services/response-stream";
import {
    API_ENDPOINTS,
    type AiAgentPlannerAgentAskRequest,
    type AiAgentPlannerAgentStartRequest,
    type AiAgentPlannerFrame,
    type AiAgentPlannerProposalAskRequest,
    type AiAgentPlannerProposalStartRequest,
} from "@/api/generated/server-api";

// Every turn of the AI Agent planner streams one NDJSON frame per thing that already happened. Aborting only
// disconnects the browser: the turn goes on on the server until a stop request ends it.
export function createAiAgentPlannerService(client: ApiClient) {
    return {
        proposalStart: (slug: string, request: AiAgentPlannerProposalStartRequest, signal?: AbortSignal) =>
            streamNdjsonFrames<AiAgentPlannerFrame>(
                client,
                API_ENDPOINTS.aiAgentPlanner.proposalStart(slug),
                request,
                signal,
            ),

        proposalAsk: (slug: string, request: AiAgentPlannerProposalAskRequest, signal?: AbortSignal) =>
            streamNdjsonFrames<AiAgentPlannerFrame>(
                client,
                API_ENDPOINTS.aiAgentPlanner.proposalAsk(slug),
                request,
                signal,
            ),

        agentStart: (slug: string, request: AiAgentPlannerAgentStartRequest, signal?: AbortSignal) =>
            streamNdjsonFrames<AiAgentPlannerFrame>(
                client,
                API_ENDPOINTS.aiAgentPlanner.agentStart(slug),
                request,
                signal,
            ),

        agentAsk: (slug: string, request: AiAgentPlannerAgentAskRequest, signal?: AbortSignal) =>
            streamNdjsonFrames<AiAgentPlannerFrame>(
                client,
                API_ENDPOINTS.aiAgentPlanner.agentAsk(slug),
                request,
                signal,
            ),
    };
}
