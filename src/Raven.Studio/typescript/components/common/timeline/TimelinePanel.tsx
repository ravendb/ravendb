import "./Timeline.scss";
import { ReactNode } from "react";
import classNames from "classnames";
import Button from "react-bootstrap/Button";
import ButtonGroup from "react-bootstrap/ButtonGroup";
import { Icon } from "components/common/Icon";
import { RichPanel, RichPanelHeader } from "components/common/RichPanel";
import { TimelineCollapse } from "./useTimelineCollapse";
import { TimelineZoom } from "./useTimelineZoom";

interface TimelinePanelProps {
    header: ReactNode;
    children: ReactNode;
    className?: string;
    isLoading?: boolean;
    isReloading?: boolean;
}

export function TimelinePanel({ header, children, className, isLoading, isReloading }: TimelinePanelProps) {
    return (
        <RichPanel className={classNames("timeline-panel", className)}>
            <RichPanelHeader className="timeline-panel-header">{header}</RichPanelHeader>
            <div
                className={classNames("timeline-panel-content", { "timeline-panel-content-reloading": isReloading })}
                aria-busy={isLoading}
            >
                {children}
            </div>
        </RichPanel>
    );
}

interface TimelineBreadcrumbProps {
    fullRangeLabel: string;
    zoomedRangeLabel: string | null;
    onReset: () => void;
}

export function TimelineBreadcrumb({ fullRangeLabel, zoomedRangeLabel, onReset }: TimelineBreadcrumbProps) {
    if (!zoomedRangeLabel) {
        return (
            <nav aria-label="Time range" className="timeline-breadcrumb">
                <span aria-current="true">{fullRangeLabel}</span>
            </nav>
        );
    }

    return (
        <nav aria-label="Time range" className="timeline-breadcrumb">
            <Button variant="link" title="Show the whole time range" onClick={onReset}>
                {fullRangeLabel}
            </Button>
            <Icon icon="chevron-right" margin="m-0" size="xs" className="timeline-breadcrumb-separator" aria-hidden />
            <span aria-current="true">{zoomedRangeLabel}</span>
        </nav>
    );
}

interface TimelineNavigationProps {
    zoom: TimelineZoom;
    collapse: TimelineCollapse;
    canZoomIn: boolean;
    onZoomIn: () => void;
}

export function TimelineNavigation({ zoom, collapse, canZoomIn, onZoomIn }: TimelineNavigationProps) {
    return (
        <div className="timeline-navigation">
            {collapse.hasSubgroups && (
                <ButtonGroup size="sm">
                    <Button
                        variant="secondary"
                        title={collapse.areAllExpanded ? "Collapse all" : "Expand all"}
                        onClick={collapse.toggleAll}
                    >
                        <Icon icon={collapse.areAllExpanded ? "fold" : "unfold"} margin="m-0" />
                    </Button>
                </ButtonGroup>
            )}
            <ButtonGroup size="sm">
                <Button variant="secondary" title="Zoom out" disabled={!zoom.isZoomed} onClick={zoom.zoomOut}>
                    <Icon icon="minus" margin="m-0" />
                </Button>
                <Button variant="secondary" title="Zoom in" disabled={!canZoomIn} onClick={onZoomIn}>
                    <Icon icon="plus" margin="m-0" />
                </Button>
            </ButtonGroup>
            <ButtonGroup size="sm">
                <Button
                    variant="secondary"
                    title="Show the earliest period"
                    disabled={!zoom.canPanBack}
                    onClick={zoom.panToStart}
                >
                    <Icon icon="corax-backward" margin="m-0" />
                </Button>
                <Button
                    variant="secondary"
                    title="Show the earlier period"
                    disabled={!zoom.canPanBack}
                    onClick={zoom.panBack}
                >
                    <Icon icon="arrow-filled-left" margin="m-0" />
                </Button>
                <Button
                    variant="secondary"
                    title="Show the later period"
                    disabled={!zoom.canPanForward}
                    onClick={zoom.panForward}
                >
                    <Icon icon="arrow-filled-right" margin="m-0" />
                </Button>
                <Button
                    variant="secondary"
                    title="Show the latest period"
                    disabled={!zoom.canPanForward}
                    onClick={zoom.panToEnd}
                >
                    <Icon icon="corax-forward" margin="m-0" />
                </Button>
            </ButtonGroup>
        </div>
    );
}
