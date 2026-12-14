import { useCallback, useMemo, useState } from "react";
import { sumBy } from "lodash";
import type { TimelineGroup } from "./Timeline";
import { getTimelineKey } from "./timelineUtils";

const MAX_ROWS_EXPANDED_BY_DEFAULT = 30;

export interface TimelineCollapseState {
    isCollapsedByDefault: boolean;
    toggledKeys: ReadonlySet<string>;
}

interface ChosenCollapseState {
    isCollapsedByDefault: boolean | null;
    toggledKeys: ReadonlySet<string>;
}

export type TimelineCollapse = ReturnType<typeof useTimelineCollapse>;

export function useTimelineCollapse(groups: TimelineGroup[]) {
    const [chosen, setChosen] = useState<ChosenCollapseState>(() => ({
        isCollapsedByDefault: null,
        toggledKeys: new Set(),
    }));

    const isCollapsedByDefault =
        chosen.isCollapsedByDefault ?? getCollapsibleRowsCount(groups) > MAX_ROWS_EXPANDED_BY_DEFAULT;
    const state: TimelineCollapseState = useMemo(
        () => ({ isCollapsedByDefault, toggledKeys: chosen.toggledKeys }),
        [isCollapsedByDefault, chosen.toggledKeys]
    );

    const subgroupKeys = useMemo(() => getSubgroupKeys(groups), [groups]);
    const hasSubgroups = subgroupKeys.length > 0;
    const isEverySubgroupExpanded = subgroupKeys.every((subgroupKey) => !isSubgroupCollapsed(state, subgroupKey));

    const toggle = useCallback(
        (subgroupKey: string) =>
            setChosen((current) => ({
                isCollapsedByDefault: current.isCollapsedByDefault ?? isCollapsedByDefault,
                toggledKeys: toggleKey(current.toggledKeys, subgroupKey),
            })),
        [isCollapsedByDefault]
    );

    const expand = useCallback(
        (subgroupKey: string) =>
            setChosen((current) => {
                const currentState: TimelineCollapseState = {
                    isCollapsedByDefault: current.isCollapsedByDefault ?? isCollapsedByDefault,
                    toggledKeys: current.toggledKeys,
                };
                if (!isSubgroupCollapsed(currentState, subgroupKey)) {
                    return current;
                }
                return { ...currentState, toggledKeys: toggleKey(current.toggledKeys, subgroupKey) };
            }),
        [isCollapsedByDefault]
    );

    const toggleAll = () => setChosen({ isCollapsedByDefault: isEverySubgroupExpanded, toggledKeys: new Set() });

    return { state, hasSubgroups, isEverySubgroupExpanded, toggle, expand, toggleAll };
}

export function isSubgroupCollapsed({ isCollapsedByDefault, toggledKeys }: TimelineCollapseState, subgroupKey: string) {
    return isCollapsedByDefault !== toggledKeys.has(subgroupKey);
}

function getSubgroupKeys(groups: TimelineGroup[]) {
    return groups.flatMap((group) => group.subgroups.map((subgroup) => getTimelineKey(group.id, subgroup.id)));
}

function getCollapsibleRowsCount(groups: TimelineGroup[]) {
    return sumBy(groups, (group) =>
        sumBy(group.subgroups, (subgroup) => sumBy(subgroup.sections, (section) => section.rows.length))
    );
}

function toggleKey(keys: ReadonlySet<string>, key: string): ReadonlySet<string> {
    const toggledKeys = new Set(keys);
    if (!toggledKeys.delete(key)) {
        toggledKeys.add(key);
    }
    return toggledKeys;
}
