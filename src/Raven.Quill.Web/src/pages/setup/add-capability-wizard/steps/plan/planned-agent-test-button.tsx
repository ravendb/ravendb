import type { ComponentProps } from "react";
import { useFormContext, useWatch } from "react-hook-form";
import { suggestionToAgentConfiguration } from "@/pages/setup/add-capability-wizard/agent-config-form";
import type { AgentFormData } from "@/pages/setup/add-capability-wizard/capability-wizard-validation";
import { useAgentPlannerWorkspace } from "@/pages/setup/add-capability-wizard/steps/plan/agent-planner-context";
import {
    isAgentBuilt,
    selectIsBuilding,
    selectIsChatWorking,
} from "@/pages/setup/add-capability-wizard/steps/plan/session/agent-plan";
import { useAgentPlannerStore } from "@/pages/setup/add-capability-wizard/steps/plan/session/agent-planner-store";
import type { AgentPlanEntry } from "@/pages/setup/add-capability-wizard/steps/plan/session/agent-planner-types";
import { TestAgentButton } from "@/pages/setup/add-capability-wizard/steps/review/test-agent-sheet";

type PlannedAgentTestButtonProps = {
    entry: AgentPlanEntry;
} & Pick<ComponentProps<typeof TestAgentButton>, "size" | "aria-describedby">;

/** Tests an agent the planner built without errors, with its unsaved edits, on the wizard's AI provider connection. */
export function PlannedAgentTestButton({ entry, ...buttonProps }: PlannedAgentTestButtonProps) {
    const { isBusy } = useAgentPlannerWorkspace();
    const { control } = useFormContext<AgentFormData>();
    const connection = useWatch({ control, name: "connection" });
    const edit = useAgentPlannerStore((state) => state.edits[entry.name]);
    const actionBindings = useAgentPlannerStore((state) => state.actionBindings[entry.name]);
    const isBuilding = useAgentPlannerStore((state) => selectIsBuilding(state, entry.name));
    const isCreatorWorking = useAgentPlannerStore((state) => selectIsChatWorking(state, entry.name));

    if (!isAgentBuilt(entry) || isBuilding || entry.errors.length > 0) {
        return null;
    }

    const review = edit ?? suggestionToAgentConfiguration(entry.config, actionBindings ?? {});

    return <TestAgentButton draft={{ connection, review }} isBusy={isBusy || isCreatorWorking} {...buttonProps} />;
}
