import { RefObject } from "react";
import { DeepPartialSkipArrayKey } from "react-hook-form";
import { StudioTranslate } from "common/i18n/resources";
import { WizardStepsListItem } from "components/common/wizard/WizardStepsList";
import { WizardRequiredField } from "components/common/wizard/wizardUtils";
import { formDestinationsUtils } from "components/common/formDestinations/utils/formDestinationsUtils";
import assertUnreachable from "components/utils/assertUnreachable";
import {
    CronServerErrors,
    EditBackupTaskFormData,
    editBackupTaskFieldsByStep,
    hasNewEncryptionKey,
    isEncryptedWithProvidedKey,
    isUnencryptedBackupOfEncryptedDatabase,
} from "./editBackupTaskValidation";
import { EncryptionFields } from "./editBackupTaskUtils";

export type EditBackupTaskStepId = "type" | "settings" | "schedule" | "destinations" | "summary";

export interface EditBackupTaskContext {
    isManual: boolean;
    isEditing: boolean;
    taskId: number | null;
    serverLimits: periodicBackupServerLimitsResponse;
    cronServerErrors: CronServerErrors;
    encryptionBeforeSnapshot: RefObject<EncryptionFields | null>;
    goToStep: (stepId: EditBackupTaskStepId) => void;
    goToStepWithValidation: (stepId: EditBackupTaskStepId) => Promise<void>;
}

const ALL_STEP_IDS: EditBackupTaskStepId[] = ["type", "settings", "schedule", "destinations", "summary"];

export function getEditBackupTaskSteps(
    isManual: boolean,
    t: StudioTranslate<"editBackupTask">
): WizardStepsListItem<EditBackupTaskStepId>[] {
    return ALL_STEP_IDS.filter((id) => !isManual || id !== "schedule").map((id) => ({ id, title: t(`steps.${id}`) }));
}

export function getEditBackupTaskStepFields(stepId: EditBackupTaskStepId): (keyof EditBackupTaskFormData)[] {
    return stepId === "summary" ? [] : editBackupTaskFieldsByStep[stepId];
}

export function getEditBackupTaskRequiredFields(
    stepId: EditBackupTaskStepId,
    formValues: DeepPartialSkipArrayKey<EditBackupTaskFormData>,
    isDatabaseEncrypted: boolean,
    t: StudioTranslate<"editBackupTask">
): WizardRequiredField[] {
    switch (stepId) {
        case "type":
            return [{ label: t("type.listLabel"), isMissing: formValues.backupType == null }];
        case "settings":
            return [
                {
                    label: t("requiredFields.responsibleNode"),
                    isMissing: formValues.isSetResponsibleNode && !formValues.responsibleNode,
                },
                {
                    label: t("settings.maxReadOps"),
                    isMissing: formValues.isSetMaxReadOpsPerSecond && formValues.maxReadOpsPerSecond == null,
                },
                {
                    label: t("settings.retentionTime"),
                    isMissing: formValues.isSetRetentionPolicy && formValues.minimumBackupAgeToKeepInSec == null,
                },
                {
                    label: t("requiredFields.encryptionKey"),
                    isMissing:
                        isEncryptedWithProvidedKey(formValues.isEncrypted, formValues.encryptionMode) &&
                        !formValues.encryptionKey,
                },
                {
                    label: t("encryption.keySavedCheckbox"),
                    isMissing:
                        hasNewEncryptionKey(
                            formValues.isEncrypted,
                            formValues.encryptionMode,
                            formValues.encryptionKey,
                            formValues.originalEncryptionKey
                        ) && !formValues.isEncryptionKeySaved,
                },
                {
                    label: t("encryption.allowUnencrypted"),
                    isMissing:
                        isUnencryptedBackupOfEncryptedDatabase(isDatabaseEncrypted, formValues.isEncrypted) &&
                        !formValues.isUnencryptedBackupAllowed,
                },
            ];
        case "schedule":
            return [
                {
                    label: t("requiredFields.schedule"),
                    isMissing: !formValues.isFullBackupEnabled && !formValues.isIncrementalBackupEnabled,
                },
                {
                    label: t("requiredFields.fullBackupSchedule"),
                    isMissing: formValues.isFullBackupEnabled && !formValues.fullBackupFrequency,
                },
                {
                    label: t("requiredFields.incrementalBackupSchedule"),
                    isMissing: formValues.isIncrementalBackupEnabled && !formValues.incrementalBackupFrequency,
                },
            ];
        case "destinations":
            return [
                {
                    label: t("requiredFields.enabledDestination"),
                    isMissing: formDestinationsUtils.getEnabledDestinationTypes(formValues.destinations).length === 0,
                },
            ];
        case "summary":
            return [];
        default:
            return assertUnreachable(stepId);
    }
}
