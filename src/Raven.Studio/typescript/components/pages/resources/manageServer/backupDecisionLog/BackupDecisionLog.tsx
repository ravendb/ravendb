import { useState } from "react";
import { isEqual } from "lodash";
import Badge from "react-bootstrap/Badge";
import { AboutViewHeading } from "components/common/AboutView";
import { EmptySet } from "components/common/EmptySet";
import { Icon } from "components/common/Icon";
import { LoadError } from "components/common/LoadError";
import { LoadingView } from "components/common/LoadingView";
import PopoverWithHoverWrapper from "components/common/PopoverWithHoverWrapper";
import pluralizeHelpers from "common/helpers/text/pluralizeHelpers";
import { clusterSelectors } from "components/common/shell/clusterSlice";
import { useAppSelector } from "components/store";
import BackupDecisionLogFilters from "./partials/BackupDecisionLogFilters";
import BackupDecisionLogInfoHub from "./partials/BackupDecisionLogInfoHub";
import BackupDecisionLogStatusCards from "./partials/BackupDecisionLogStatusCards";
import BackupDecisionLogTable from "./partials/BackupDecisionLogTable";
import { BackupDecisionFilters, BackupDecisionLogDetails, emptyBackupDecisionFilters } from "./backupDecisionLogTypes";
import { useBackupDecisionLog } from "./hooks/useBackupDecisionLog";

export default function BackupDecisionLog() {
    const localNodeTag = useAppSelector(clusterSelectors.localNodeTag);
    const [filters, setFilters] = useState<BackupDecisionFilters>(emptyBackupDecisionFilters);
    const { details, lastDetails, isError, reconnect } = useBackupDecisionLog(filters);

    const isFiltering = !isEqual(filters, emptyBackupDecisionFilters);

    return (
        <div className="content-padding vstack">
            <div className="hstack justify-content-between mb-4">
                <AboutViewHeading
                    title={
                        <>
                            Backup Decision Log
                            <PopoverWithHoverWrapper
                                message={`Shows decisions made by node ${localNodeTag} only. Each node keeps its own log.`}
                                wrapperClassName="d-flex"
                            >
                                <Badge bg="secondary" pill className="fs-5 ms-2">
                                    <Icon icon="node" />
                                    Node {localNodeTag}
                                </Badge>
                            </PopoverWithHoverWrapper>
                        </>
                    }
                    icon="backup-decision-log"
                    marginBottom={0}
                />
                <BackupDecisionLogInfoHub />
            </div>
            {lastDetails && (
                <>
                    <BackupDecisionLogStatusCards
                        summary={lastDetails.Summary}
                        runnerStartTime={lastDetails.RunnerStartTime}
                    />
                    <BackupDecisionLogFilters
                        filters={filters}
                        onChange={setFilters}
                        databaseNames={lastDetails.Databases}
                        tasks={lastDetails.Tasks}
                        matchCount={details?.TotalResults ?? null}
                    />
                </>
            )}
            <BackupDecisionLogContent
                details={details}
                isError={isError}
                isFiltering={isFiltering}
                onRefresh={reconnect}
            />
        </div>
    );
}

interface BackupDecisionLogContentProps {
    details: BackupDecisionLogDetails | null;
    isError: boolean;
    isFiltering: boolean;
    onRefresh: () => void;
}

function BackupDecisionLogContent({ details, isError, isFiltering, onRefresh }: BackupDecisionLogContentProps) {
    if (!details && isError) {
        return <LoadError error="Unable to load the backup decision log" refresh={onRefresh} />;
    }
    if (!details) {
        return <LoadingView />;
    }
    if (details.Entries.length === 0) {
        return <EmptySet>{isFiltering ? "No decisions match the current filters" : "No decisions yet"}</EmptySet>;
    }

    const shownCount = details.Entries.length;
    const isSubsetShown = shownCount < details.TotalResults;
    const eventsText = pluralizeHelpers.pluralize(details.TotalResults, "event", "events", true);

    return (
        <>
            {isSubsetShown && (
                <div className="text-muted mb-2">
                    Showing the newest {shownCount.toLocaleString()} of {details.TotalResults.toLocaleString()}{" "}
                    {eventsText}. Use filters to see older ones.
                </div>
            )}
            <BackupDecisionLogTable entries={details.Entries} />
        </>
    );
}
