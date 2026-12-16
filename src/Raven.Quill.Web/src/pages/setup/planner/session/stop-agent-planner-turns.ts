import { api } from "@/api/api";

/**
 * Asks every AI Agent planner turn of the app to stop before something clears its plan: a proposal turn still
 * ending would write its plan id back. A stop is only a signal, so a turn can still end after the plan is cleared.
 */
export async function stopAgentPlannerTurns(slug: string) {
    const plan = await api.services.aiAgentPlanner.planGet(slug).catch(() => null);
    const agents = Object.keys(plan?.plan.entries ?? {});

    await Promise.all([
        api.services.aiAgentPlanner.stop(slug, { agent: "Proposal" }).catch(() => undefined),
        ...agents.map((name) =>
            api.services.aiAgentPlanner.stop(slug, { agent: "Agent", name }).catch(() => undefined),
        ),
    ]);
}
