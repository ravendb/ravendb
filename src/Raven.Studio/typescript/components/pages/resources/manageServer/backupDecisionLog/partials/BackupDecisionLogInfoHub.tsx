import AboutViewFloating, { AccordionItemWrapper } from "components/common/AboutView";
import { clusterSelectors } from "components/common/shell/clusterSlice";
import { useAppSelector } from "components/store";

export default function BackupDecisionLogInfoHub() {
    const localNodeTag = useAppSelector(clusterSelectors.localNodeTag);

    return (
        <AboutViewFloating>
            <AccordionItemWrapper targetId="about" icon="about" color="info">
                <p>
                    This view shows the decisions the backup scheduler made on node <strong>{localNodeTag}</strong> for{" "}
                    <strong>periodic backup tasks</strong>: when each backup started, waited, was held back, failed,
                    completed, or was cancelled, and why.
                </p>
                <ul>
                    <li className="margin-top-xxs">
                        Each node keeps its own log.
                        <br />
                        To see another node&apos;s decisions, open this view on that node.
                    </li>
                    <li className="margin-top-xxs">
                        The <strong>cards</strong> at the top summarize backup activity on this node.
                        <br />
                        The <strong>table</strong> lists past decisions.
                    </li>
                    <li className="margin-top-xxs">
                        <strong>Event</strong> types:
                        <ul>
                            <li>
                                <strong>Waiting</strong> - the backup is not due yet, or the scheduler deferred or
                                skipped it. For example, the node reached the limit on how many databases could back up
                                at once, or another node was responsible for the task. See the <strong>Reason</strong>{" "}
                                column for details.
                            </li>
                            <li>
                                <strong>Held back</strong> - a condition prevented the backup from starting. For
                                example, the server was low on memory or all destinations for the task were disabled.
                            </li>
                            <li>
                                <strong>Started</strong> - the backup began running.
                            </li>
                            <li>
                                <strong>Completed</strong> - the backup finished successfully.
                            </li>
                            <li>
                                <strong>Failed</strong> - the backup could not start or failed while running. The{" "}
                                <strong>Reason</strong> column shows the error message.
                            </li>
                            <li>
                                <strong>Cancelled</strong> - the backup was cancelled, for example by a user or because
                                its task was disabled.
                            </li>
                        </ul>
                    </li>
                    <li className="margin-top-xxs">
                        Rows marked <strong>Server-wide</strong> in the <strong>Database</strong> column show decisions
                        the scheduler made for the node as a whole.
                    </li>
                    <li className="margin-top-xxs">
                        Consecutive identical decisions are grouped in one row. The row shows how many times the
                        decision occurred and the times of the first and last occurrences.
                    </li>
                    <li className="margin-top-xxs">
                        Task logs and the server-wide log each keep a limited number of recent rows in memory. When a
                        log is full, a new row replaces the oldest one. Restarting the server clears the logs. Reloading
                        the view clears any rows still displayed for deleted tasks.
                    </li>
                    <li className="margin-top-xxs">
                        <strong>One-time backups</strong> are not logged.
                        <br />
                        While a one-time backup runs, its database is included in the <strong>Running now</strong>{" "}
                        count.
                    </li>
                </ul>
            </AccordionItemWrapper>
        </AboutViewFloating>
    );
}
