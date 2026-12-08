import { ErrorFieldTarget, SectionNavItem } from "components/pages/database/tasks/importData/shared/importNav";

export const SOURCE_AND_DESTINATION_SECTION: SectionNavItem = {
    id: "source-and-destination",
    label: "sections.sourceAndDestination",
    icon: "list",
};

export const CSV_OPTIONS_SECTION: SectionNavItem = {
    id: "csv-options",
    label: "sections.csvOptions",
    icon: "document",
};

export const SECTION_NAV: SectionNavItem[] = [SOURCE_AND_DESTINATION_SECTION, CSV_OPTIONS_SECTION];

export const ERROR_FIELD_TARGETS: ErrorFieldTarget[] = [
    { path: "source", sectionId: SOURCE_AND_DESTINATION_SECTION.id },
    { path: "csvOptions", sectionId: CSV_OPTIONS_SECTION.id },
];
