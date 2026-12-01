import { upperFirst } from "lodash";
import Button from "react-bootstrap/Button";
import appUrl from "common/appUrl";
import { Icon } from "components/common/Icon";
import { accessManagerSelectors } from "components/common/shell/accessManagerSliceSelectors";
import useBoolean from "components/hooks/useBoolean";
import { useAppSelector } from "components/store";
import { BackupRunDetailsModal } from "./BackupRunDetailsModal";
import { BackupRunReference, getTaskNotes } from "./backupHistoryUtils";

function useTaskEditUrl(run: BackupRunReference): string | null {
    const hasDatabaseAdminAccess = useAppSelector(accessManagerSelectors.getHasDatabaseAdminAccess)(run.databaseName);
    const isClusterAdminOrClusterNode = useAppSelector(accessManagerSelectors.isClusterAdminOrClusterNode);

    if (run.taskId <= 0 || run.isTaskDeleted) {
        return null;
    }

    if (run.serverWideTaskName != null) {
        return isClusterAdminOrClusterNode ? appUrl.forEditServerWideBackup(run.serverWideTaskName) : null;
    }

    return hasDatabaseAdminAccess
        ? appUrl.forEditPeriodicBackupTask(run.databaseName, "Backups", false, run.taskId)
        : null;
}

export function BackupTaskLabel({ run }: { run: BackupRunReference }) {
    const editUrl = useTaskEditUrl(run);
    const { taskName } = run;
    const taskNotes = upperFirst(getTaskNotes(run.shardNumber, run.isTaskDeleted).join(", "));

    return (
        <div className="backup-history-task-label">
            {editUrl ? (
                <a href={editUrl} className="text-truncate" title={taskName}>
                    {taskName}
                </a>
            ) : (
                <span className="text-truncate" title={taskName}>
                    {taskName}
                </span>
            )}
            {taskNotes && (
                <small className="text-muted text-truncate" title={taskNotes}>
                    {taskNotes}
                </small>
            )}
        </div>
    );
}

export function BackupNodeTag({ nodeTag }: { nodeTag: string }) {
    if (!nodeTag) {
        return null;
    }

    return (
        <>
            <Icon icon="node" color="node" />
            {nodeTag}
        </>
    );
}

interface BackupDetailsButtonProps {
    run: BackupRunReference;
    isServerWide: boolean;
    isIconOnly?: boolean;
}

const DETAILS_BUTTON_LABEL = "Show details";

export function BackupDetailsButton({ run, isServerWide, isIconOnly }: BackupDetailsButtonProps) {
    const { value: isDetailsOpen, setTrue: openDetails, setFalse: closeDetails } = useBoolean(false);

    return (
        <>
            {isIconOnly ? (
                <Button
                    variant="link"
                    className="p-0"
                    title={DETAILS_BUTTON_LABEL}
                    aria-label={DETAILS_BUTTON_LABEL}
                    onClick={openDetails}
                >
                    <Icon icon="preview" margin="m-0" />
                </Button>
            ) : (
                <Button variant="secondary" size="sm" className="text-nowrap" onClick={openDetails}>
                    <Icon icon="preview" />
                    {DETAILS_BUTTON_LABEL}
                </Button>
            )}
            {isDetailsOpen && <BackupRunDetailsModal run={run} isServerWide={isServerWide} onClose={closeDetails} />}
        </>
    );
}
