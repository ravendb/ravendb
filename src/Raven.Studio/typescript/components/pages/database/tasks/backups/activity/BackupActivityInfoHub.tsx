import { AboutViewFloating, AccordionItemWrapper } from "components/common/AboutView";

interface BackupActivityInfoHubProps {
    isServerWide: boolean;
}

export function BackupActivityInfoHub({ isServerWide }: BackupActivityInfoHubProps) {
    return (
        <AboutViewFloating>
            <AccordionItemWrapper targetId="about" icon="about" color="info">
                <p>
                    <strong>Backup Activity</strong> shows backup history across the cluster for{" "}
                    {isServerWide ? "all databases you can access" : "this database"}. It includes scheduled backups,
                    one-time backups, and runs started with &quot;Backup now&quot;. The default timespan covers up to 7
                    days. To change it, open <strong>Filter</strong> and select an option under{" "}
                    <strong>Timespan</strong>.
                </p>
                <div>
                    Each run has one of these statuses:
                    <ul>
                        <li className="margin-top-xxs">
                            <strong>Completed</strong> - The backup finished successfully.
                        </li>
                        <li className="margin-top-xxs">
                            <strong>Failed</strong> - The backup ended with an error or could not start.
                        </li>
                        <li className="margin-top-xxs">
                            <strong>Skipped</strong> - An incremental backup found no changes since the last backup.
                            <br />
                            Consecutive skipped runs can appear as a single entry.
                        </li>
                        <li className="margin-top-xxs">
                            <strong>Canceled</strong> - The backup stopped in response to a cancellation request.
                        </li>
                    </ul>
                </div>
                <div>
                    View the runs in:
                    <ul>
                        <li className="margin-top-xxs">
                            <strong>Timeline</strong> - See when backups ran on each node, with overlapping runs
                            highlighted.
                            <br />
                            Use <strong>+</strong> and <strong>−</strong> to zoom in and out within the selected
                            timespan.
                            <br />
                            Once you zoom in, use the arrows to move earlier or later.
                        </li>
                        <li className="margin-top-xxs">
                            <strong>List</strong> - View backup runs in a sortable table
                            {isServerWide && ", with the option to sort by database"}.<br />
                            By default, <strong>Group by</strong> is set to <strong>Merge incremental backups</strong>.
                            Expand a full backup to see the runs grouped with it, or choose <strong>None</strong> to
                            turn off grouping.
                        </li>
                    </ul>
                </div>
                <p>
                    To inspect a backup, select an individual run in <strong>Timeline</strong> or use{" "}
                    <strong>Show details</strong> (the eye icon) in <strong>List</strong>. The details can include
                    errors, what was backed up, and upload results.
                </p>
                <p>
                    Each node stores its own backup history.
                    <br />
                    If Studio can&apos;t load a node&apos;s records, it shows a warning alongside the available results.
                </p>
                <p>
                    History is kept for 30 days by default (configurable). On each node that hosts{" "}
                    {isServerWide ? "a database" : "the database"}, the latest successful full backup entry for each
                    existing task is kept beyond that period.
                </p>
            </AccordionItemWrapper>
        </AboutViewFloating>
    );
}
