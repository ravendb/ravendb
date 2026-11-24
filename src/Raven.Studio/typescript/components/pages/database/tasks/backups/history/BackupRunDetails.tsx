import { useAsync } from "react-async-hook";
import Badge from "react-bootstrap/Badge";
import Code from "components/common/Code";
import { EmptySet } from "components/common/EmptySet";
import { LoadError } from "components/common/LoadError";
import { LoadingView } from "components/common/LoadingView";
import { databaseSelectors } from "components/common/shell/databaseSliceSelectors";
import { useServices } from "components/hooks/useServices";
import { useAppSelector } from "components/store";
import { BackupRunReference } from "./backupHistoryUtils";

export function BackupRunDetails({ run }: { run: BackupRunReference }) {
    const databaseName = useAppSelector(databaseSelectors.activeDatabaseName);
    const { tasksService } = useServices();
    const { taskId, shardNumber, entry } = run;

    const asyncResult = useAsync(
        () =>
            tasksService.getBackupResult(databaseName, {
                taskId,
                createdAt: entry.CreatedAt,
                nodeTag: entry.NodeTag,
                shardNumber,
            }),
        [databaseName, taskId, shardNumber, entry.CreatedAt, entry.NodeTag]
    );

    return (
        <div className="backup-run-details vstack gap-3">
            {entry.Error && (
                <div>
                    <div className="small-label mb-1">Error</div>
                    <Code code={entry.Error} language="plaintext" className="backup-run-code" wrappable />
                </div>
            )}
            <div>
                <div className="d-flex align-items-center justify-content-between mb-1">
                    <span className="small-label">Log</span>
                    <Badge pill bg="info">
                        All dates are in UTC
                    </Badge>
                </div>
                {asyncResult.loading && <LoadingView />}
                {asyncResult.error && <LoadError refresh={asyncResult.execute} />}
                {asyncResult.status === "success" &&
                    (asyncResult.result?.Messages?.length ? (
                        <Code
                            code={asyncResult.result.Messages.join("\n")}
                            language="plaintext"
                            className="backup-run-code"
                            wrappable
                        />
                    ) : (
                        <EmptySet compact>No log was saved for this backup</EmptySet>
                    ))}
            </div>
        </div>
    );
}
