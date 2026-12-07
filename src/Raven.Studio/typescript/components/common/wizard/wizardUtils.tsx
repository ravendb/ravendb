import { Condition } from "components/common/ConditionalPopover";
import { useStudioTranslation } from "hooks/useStudioTranslation";

export interface WizardRequiredField {
    label: string;
    isMissing: boolean;
}

function getRequiredFieldsCondition(requiredFields: WizardRequiredField[]): Condition {
    const missingFieldLabels = requiredFields.filter((x) => x.isMissing).map((x) => x.label);

    return {
        isActive: missingFieldLabels.length > 0,
        message: <MissingRequiredFieldsMessage labels={missingFieldLabels} />,
    };
}

function MissingRequiredFieldsMessage({ labels }: { labels: string[] }) {
    const t = useStudioTranslation("common");

    return (
        <>
            {t("wizard.missingRequiredFields")}
            <ul className="mb-0 mt-1 ps-3">
                {labels.map((label, idx) => (
                    <li key={idx}>{label}</li>
                ))}
            </ul>
        </>
    );
}

export const wizardUtils = {
    getRequiredFieldsCondition,
};
