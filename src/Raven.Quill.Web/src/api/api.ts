import { createApiClient, type ApiClient, type ApiClientOptions } from "@/api/http-client";
import { createServerApi, type ServerApi } from "@/api/generated/server-api";
import { createAgentTestService } from "@/api/custom-services/agent-test-service";
import { createAiAgentPlannerService } from "@/api/custom-services/ai-agent-planner-service";
import { createAssistantService } from "@/api/custom-services/assistant-service";
import { createCertificatesService } from "@/api/custom-services/certificates-service";
import { createMigrationService } from "@/api/custom-services/migration-service";
import { createCertificatesQueries } from "@/api/queries/certificates-queries";
import { createAppsQueries } from "@/api/queries/apps-queries";
import { createAgentsQueries } from "@/api/queries/agents-queries";
import { createAssistantQueries } from "@/api/queries/assistant-queries";
import { createChannelsQueries } from "@/api/queries/channels-queries";
import { createChatWidgetQueries } from "@/api/queries/chat-widget-queries";
import { createEmbedLinksQueries } from "@/api/queries/embed-links-queries";
import { createBootstrapQueries } from "@/api/queries/bootstrap-queries";
import { createSetupQueries } from "@/api/queries/setup-queries";
import { createAiAgentPlannerQueries } from "@/api/queries/ai-agent-planner-queries";
import { createAiConnectionStringsQueries } from "@/api/queries/ai-connection-strings-queries";
import { createAiModelsQueries } from "@/api/queries/ai-models-queries";
import { createStatsQueries } from "@/api/queries/stats-queries";
import { createSettingsQueries } from "@/api/queries/settings-queries";
import { createSlackQueries } from "@/api/queries/slack-queries";
import { createDiscordQueries } from "@/api/queries/discord-queries";
import { createDnsQueries } from "@/api/queries/dns-queries";

export type ApiServices = ServerApi & {
    agentTest: ReturnType<typeof createAgentTestService>;
    agentPlanner: ReturnType<typeof createAiAgentPlannerService>;
    assistantChat: ReturnType<typeof createAssistantService>;
    certificates: ReturnType<typeof createCertificatesService>;
    migration: ReturnType<typeof createMigrationService>;
};

export type ApiQueries = {
    bootstrap: ReturnType<typeof createBootstrapQueries>;
    apps: ReturnType<typeof createAppsQueries>;
    agents: ReturnType<typeof createAgentsQueries>;
    assistant: ReturnType<typeof createAssistantQueries>;
    channels: ReturnType<typeof createChannelsQueries>;
    slack: ReturnType<typeof createSlackQueries>;
    discord: ReturnType<typeof createDiscordQueries>;
    chatWidget: ReturnType<typeof createChatWidgetQueries>;
    embedLinks: ReturnType<typeof createEmbedLinksQueries>;
    setup: ReturnType<typeof createSetupQueries>;
    aiAgentPlanner: ReturnType<typeof createAiAgentPlannerQueries>;
    aiConnectionStrings: ReturnType<typeof createAiConnectionStringsQueries>;
    aiModels: ReturnType<typeof createAiModelsQueries>;
    stats: ReturnType<typeof createStatsQueries>;
    settings: ReturnType<typeof createSettingsQueries>;
    certificates: ReturnType<typeof createCertificatesQueries>;
    dns: ReturnType<typeof createDnsQueries>;
};

export type Api = {
    client: ApiClient;
    queries: ApiQueries;
    services: ApiServices;
};

export function createApi(options?: ApiClientOptions): Api {
    const client = createApiClient(options);
    const generatedServices = createServerApi(client);
    const services = {
        ...generatedServices,
        agentTest: createAgentTestService(client),
        agentPlanner: createAiAgentPlannerService(client),
        assistantChat: createAssistantService(client),
        certificates: createCertificatesService(client),
        migration: createMigrationService(client),
    };

    return {
        client,
        services,
        queries: {
            bootstrap: createBootstrapQueries(services.bootstrap),
            apps: createAppsQueries(services.apps),
            agents: createAgentsQueries(services.agents),
            assistant: createAssistantQueries(services.assistant),
            channels: createChannelsQueries(services.channels),
            slack: createSlackQueries(services.slack),
            discord: createDiscordQueries(services.discord),
            chatWidget: createChatWidgetQueries(services.iframe),
            embedLinks: createEmbedLinksQueries(services.embedLinks),
            setup: createSetupQueries(services.setup),
            aiAgentPlanner: createAiAgentPlannerQueries(services.aiAgentPlanner),
            aiConnectionStrings: createAiConnectionStringsQueries(services.aiConnectionStrings),
            aiModels: createAiModelsQueries(services.aiModels),
            stats: createStatsQueries(services.stats),
            settings: createSettingsQueries(services.settings),
            certificates: createCertificatesQueries(services.certificates),
            dns: createDnsQueries(services.dns),
        },
    };
}

export const api = createApi();
