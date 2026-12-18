import React from "react";
import backupNowPeriodicCommand from "commands/database/tasks/backupNowPeriodicCommand";
import notificationCenter from "common/notifications/notificationCenter";
import activeDatabaseTracker = require("common/shell/activeDatabaseTracker");
import configurationConstants from "configuration";
import useConfirm from "components/common/ConfirmDialog";
import RichAlert from "components/common/RichAlert";
import { useAppSelector } from "components/store";
import { clusterSelectors } from "components/common/shell/clusterSlice";
import { databaseSelectors } from "components/common/shell/databaseSliceSelectors";
import StartBackupOperationResult = Raven.Client.Documents.Operations.Backups.StartBackupOperationResult;
import OperationExceptionResult = Raven.Client.Documents.Operations.OperationExceptionResult;

interface ServerError {
    Type: string;
    Message: string;
}

interface UseBackupNowProps {
    taskId: number;
    taskName: string;
    onStarted: () => void;
}

export function useBackupNow({ taskId, taskName, onStarted }: UseBackupNowProps) {
    const confirm = useConfirm();
    const databaseName = useAppSelector(databaseSelectors.activeDatabaseName);
    const isSharded = !!useAppSelector(databaseSelectors.activeDatabase)?.isSharded;
    const localNodeTag = useAppSelector(clusterSelectors.localNodeTag);

    function startBackup(isFullBackup: boolean, ignoreConcurrencyLimit = false) {
        new backupNowPeriodicCommand(databaseName, taskId, isFullBackup, taskName, ignoreConcurrencyLimit)
            .execute()
            .done((result: StartBackupOperationResult) => {
                onStarted();

                if (result.ResponsibleNode !== localNodeTag) {
                    return;
                }

                if (isSharded) {
                    watchShardedBackup(result.OperationId, isFullBackup);
                } else {
                    openOperationDetails(result.OperationId);
                }
            })
            .fail((response: JQueryXHR) => {
                if (backupNowPeriodicCommand.isConcurrentBackupsLimitReached(response.responseJSON)) {
                    confirmRunAnyway(response.responseJSON, isFullBackup);
                }
            });
    }

    function watchShardedBackup(operationId: number, isFullBackup: boolean) {
        let isDetailsOpen = false;

        const openDetailsOnce = () => {
            if (!isDetailsOpen) {
                isDetailsOpen = true;
                openOperationDetails(operationId);
            }
        };

        notificationCenter.instance
            .monitorOperation(activeDatabaseTracker.default.database(), operationId, openDetailsOnce)
            .done(openDetailsOnce)
            .fail((error: OperationExceptionResult) => {
                if (backupNowPeriodicCommand.isConcurrentBackupsLimitReached(error)) {
                    confirmRunAnyway(error, isFullBackup);
                    return;
                }

                openDetailsOnce();
            });
    }

    async function confirmRunAnyway(error: ServerError, isFullBackup: boolean) {
        const isConfirmed = await confirm({
            title: "Backup didn't start",
            icon: "warning",
            actionColor: "warning",
            message: (
                <>
                    <RichAlert variant="warning">{getMessageWithoutStackTrace(error)}</RichAlert>
                    <div>
                        Run it anyway? It will start now, in addition to the backups already running on that node.
                    </div>
                    <small className="text-muted">
                        The limit is set by {configurationConstants.backup.maxNumberOfConcurrentBackups}.
                    </small>
                </>
            ),
            confirmText: "Run anyway",
            confirmIcon: "backup",
        });

        if (isConfirmed) {
            startBackup(isFullBackup, true);
        }
    }

    return { startBackup };
}

function openOperationDetails(operationId: number) {
    notificationCenter.instance.openDetailsForOperationById(activeDatabaseTracker.default.database(), operationId);
}

function getMessageWithoutStackTrace({ Type, Message }: ServerError): string {
    const [firstLine] = Message.split(/\r?\n/);
    const typePrefix = `${Type}: `;

    return firstLine.startsWith(typePrefix) ? firstLine.slice(typePrefix.length) : firstLine;
}
