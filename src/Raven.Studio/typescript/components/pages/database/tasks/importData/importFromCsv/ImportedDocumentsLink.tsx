import React from "react";
import Button from "react-bootstrap/Button";
import { Icon } from "components/common/Icon";
import { useStudioTranslation } from "components/hooks/useStudioTranslation";
import { useAppSelector } from "components/store";
import { databaseSelectors } from "components/common/shell/databaseSliceSelectors";
import appUrl = require("common/appUrl");

interface ImportedDocumentsLinkProps {
    collection: string | null;
    onClick: () => void;
}

export default function ImportedDocumentsLink({ collection, onClick }: ImportedDocumentsLinkProps) {
    const t = useStudioTranslation("importData");
    const databaseName = useAppSelector(databaseSelectors.activeDatabaseName);
    const label = collection ? t("csv.goToCollection", { collection }) : t("csv.goToDocuments");

    return (
        <Button
            variant="primary"
            className="rounded-pill text-truncate"
            title={label}
            href={appUrl.forDocuments(collection, databaseName)}
            onClick={onClick}
        >
            <Icon icon="documents" /> {label}
        </Button>
    );
}
