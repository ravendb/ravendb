import type { ApiClient } from "@/api/http-client";
import { streamNdjsonFrames } from "@/api/custom-services/response-stream";
import {
    API_ENDPOINTS,
    type MigrationAreaAskRequest,
    type MigrationAreaStartRequest,
    type MigrationFrame,
    type MigrationProposalAskRequest,
    type MigrationProposalStartRequest,
} from "@/api/generated/server-api";

// The generated client hands back the raw response and cannot be cancelled. Every planner turn streams
// one NDJSON frame per thing that already happened, which the view shows as it arrives. Aborting only
// disconnects the browser: the turn goes on on the server until migrationStop ends it.
export function createMigrationService(client: ApiClient) {
    return {
        proposalStart: (request: MigrationProposalStartRequest, signal?: AbortSignal) =>
            streamNdjsonFrames<MigrationFrame>(client, API_ENDPOINTS.setup.migrationProposalStart, request, signal),

        proposalAsk: (request: MigrationProposalAskRequest, signal?: AbortSignal) =>
            streamNdjsonFrames<MigrationFrame>(client, API_ENDPOINTS.setup.migrationProposalAsk, request, signal),

        areaStart: (request: MigrationAreaStartRequest, signal?: AbortSignal) =>
            streamNdjsonFrames<MigrationFrame>(client, API_ENDPOINTS.setup.migrationAreaStart, request, signal),

        areaAsk: (request: MigrationAreaAskRequest, signal?: AbortSignal) =>
            streamNdjsonFrames<MigrationFrame>(client, API_ENDPOINTS.setup.migrationAreaAsk, request, signal),
    };
}

export type MigrationService = ReturnType<typeof createMigrationService>;
