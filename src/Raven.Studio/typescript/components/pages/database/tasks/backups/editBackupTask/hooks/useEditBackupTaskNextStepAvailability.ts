import { useFormContext, useWatch } from "react-hook-form";
import { useAppSelector } from "components/store";
import { databaseSelectors } from "components/common/shell/databaseSliceSelectors";
import { wizardUtils } from "components/common/wizard/wizardUtils";
import { useStudioTranslation } from "hooks/useStudioTranslation";
import { EditBackupTaskFormData } from "../utils/editBackupTaskValidation";
import {
    EditBackupTaskContext,
    EditBackupTaskStepId,
    getEditBackupTaskRequiredFields,
} from "../utils/editBackupTaskSteps";
import { useEditBackupTaskRestrictions } from "./useEditBackupTaskRestrictions";

export function useEditBackupTaskNextStepAvailability(
    currentStepId: EditBackupTaskStepId,
    context: EditBackupTaskContext
) {
    const { control } = useFormContext<EditBackupTaskFormData>();
    const formValues = useWatch({ control });
    const isDatabaseEncrypted = useAppSelector(databaseSelectors.activeDatabase).isEncrypted;
    const { isCreationBlocked } = useEditBackupTaskRestrictions(context);
    const t = useStudioTranslation("editBackupTask");

    const requiredFieldsCondition = wizardUtils.getRequiredFieldsCondition(
        getEditBackupTaskRequiredFields(currentStepId, formValues, isDatabaseEncrypted, t)
    );

    return {
        requiredFieldsCondition,
        canGoToNextStep: !isCreationBlocked && !requiredFieldsCondition.isActive,
    };
}
