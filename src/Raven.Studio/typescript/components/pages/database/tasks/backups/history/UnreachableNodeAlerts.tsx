import classNames from "classnames";
import RichAlert from "components/common/RichAlert";
import BackupHistoryUnreachableNode = Raven.Server.Documents.PeriodicBackup.BackupHistory.BackupHistoryUnreachableNode;

interface UnreachableNodeAlertsProps {
    nodes: BackupHistoryUnreachableNode[];
    reportedNodeTags?: string[];
    className?: string;
}

export function UnreachableNodeAlerts({ nodes, reportedNodeTags = [], className }: UnreachableNodeAlertsProps) {
    const newNodes = nodes.filter((node) => !reportedNodeTags.includes(node.NodeTag));

    if (newNodes.length === 0) {
        return null;
    }

    return (
        <div className={classNames("d-flex flex-column gap-2", className)}>
            {newNodes.map((node) => (
                <RichAlert key={node.NodeTag} variant="warning">
                    The history of node {node.NodeTag} could not be loaded: {node.Error}
                </RichAlert>
            ))}
        </div>
    );
}
