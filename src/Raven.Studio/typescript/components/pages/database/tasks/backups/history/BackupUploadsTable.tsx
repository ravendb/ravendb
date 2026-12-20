import genUtils from "common/generalUtils";
import { Icon } from "components/common/Icon";
import { ResultTable } from "components/common/ResultTable";
import { ThemeColor } from "components/models/common";
import IconName from "typings/server/icons";
import { formatDurationInMs } from "./backupHistoryUtils";
import BackupResult = Raven.Client.Documents.Operations.Backups.BackupResult;
import CloudUploadStatus = Raven.Client.Documents.Operations.Backups.CloudUploadStatus;

type UploadKey = "S3Backup" | "AzureBackup" | "GoogleCloudBackup" | "GlacierBackup" | "FtpBackup";

const UPLOAD_DESTINATIONS: { key: UploadKey; label: string }[] = [
    { key: "S3Backup", label: "Amazon S3" },
    { key: "AzureBackup", label: "Azure" },
    { key: "GoogleCloudBackup", label: "Google Cloud" },
    { key: "GlacierBackup", label: "Amazon Glacier" },
    { key: "FtpBackup", label: "FTP" },
];

interface UploadStatusInfo {
    label: string;
    icon: IconName;
    color: ThemeColor;
}

export function BackupUploadsTable({ result }: { result: Pick<BackupResult, UploadKey> }) {
    const uploads = UPLOAD_DESTINATIONS.map(({ key, label }) => ({ label, status: result[key] })).filter(
        ({ status }) => status && (!status.Skipped || status.Exception)
    );

    if (uploads.length === 0) {
        return null;
    }

    return (
        <ResultTable className="mb-0">
            <thead>
                <tr>
                    <th>Upload to</th>
                    <th>Status</th>
                    <th>Size</th>
                    <th>Duration</th>
                </tr>
            </thead>
            <tbody>
                {uploads.map(({ label, status }) => {
                    const statusInfo = getUploadStatusInfo(status);

                    return (
                        <tr key={label}>
                            <td className="result-table-name">{label}</td>
                            <td>
                                <span className={`text-${statusInfo.color}`}>
                                    <Icon icon={statusInfo.icon} color={statusInfo.color} />
                                    {statusInfo.label}
                                </span>
                            </td>
                            <td>{formatUploadedSize(status)}</td>
                            <td>
                                {formatDurationInMs(
                                    status.FullBackupDurationInMs ?? status.IncrementalBackupDurationInMs
                                )}
                            </td>
                        </tr>
                    );
                })}
            </tbody>
        </ResultTable>
    );
}

function getUploadStatusInfo(status: CloudUploadStatus): UploadStatusInfo {
    if (status.Exception) {
        return { label: "Failed", icon: "cancel", color: "danger" };
    }

    switch (status.UploadProgress?.UploadState) {
        case "Done":
            return { label: "Uploaded", icon: "check", color: "success" };
        case "Aborted":
            return { label: "Aborted", icon: "cancel", color: "warning" };
        default:
            return { label: "Not finished", icon: "warning", color: "warning" };
    }
}

function formatUploadedSize(status: CloudUploadStatus) {
    const progress = status.UploadProgress;
    if (!progress?.TotalInBytes) {
        return "-";
    }

    const total = genUtils.formatBytesToSize(progress.TotalInBytes);
    const isFullyUploaded = progress.UploadState === "Done" && !status.Exception;

    return isFullyUploaded ? total : `${genUtils.formatBytesToSize(progress.UploadedInBytes)} of ${total}`;
}
