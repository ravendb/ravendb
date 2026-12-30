import { useFormContext } from "react-hook-form";
import { toast } from "sonner";
import { useSetupWizardStore } from "@/pages/setup/add-app-wizard/app-wizard-store";
import type { AppFormData } from "@/pages/setup/add-app-wizard/app-wizard-validation";
import {
    buildConnectionString,
    DEFAULT_PORT_BY_PROVIDER,
    parseConnectionString,
    type Provider,
} from "@/pages/setup/add-app-wizard/connection-string";

type ExternalConnection = AppFormData["externalConnection"];

export function useConnectionSync() {
    const { getValues, setValue } = useFormContext<AppFormData>();
    const clearDiscoverSchemas = useSetupWizardStore((state) => state.clearDiscoverSchemas);

    const changeProvider = (provider: Provider) => {
        // Schema names are written the way the previous source type stores them, and an empty list makes Oracle
        // discover every schema.
        if (provider !== getValues("externalConnection.provider")) {
            clearDiscoverSchemas();
        }

        setValue("externalConnection.provider", provider, { shouldDirty: true, shouldValidate: true });
        setValue("externalConnection.fields.port", DEFAULT_PORT_BY_PROVIDER[provider], {
            shouldDirty: true,
            shouldValidate: true,
        });
    };

    const changeMode = (mode: ExternalConnection["mode"]) => {
        const connection = getValues("externalConnection");

        if (mode === "raw") {
            // Half-filled details would overwrite the string with a fragment, so it only
            // regenerates once every field is in.
            if (hasCompleteFields(connection.fields)) {
                setValue(
                    "externalConnection.connectionString",
                    buildConnectionString(connection.provider, connection.fields),
                    { shouldDirty: true, shouldValidate: true },
                );
            }
        } else if (connection.connectionString.trim() !== "") {
            // A blank string has nothing to read - wiping the details with it would throw away
            // whatever was already typed there.
            const { values, droppedKeywords, hasRecognizedKeywords } = parseConnectionString(
                connection.provider,
                connection.connectionString,
            );

            // Same protection when nothing in the string maps to a detail field: the details
            // keep what was typed, and the warning names what could not be carried over.
            if (hasRecognizedKeywords) {
                setValue("externalConnection.fields", values, { shouldDirty: true, shouldValidate: true });
            }
            warnAboutDroppedKeywords(droppedKeywords);
        }

        setValue("externalConnection.mode", mode, { shouldDirty: true, shouldValidate: true });
    };

    return { changeProvider, changeMode };
}

function hasCompleteFields(fields: ExternalConnection["fields"]): boolean {
    return (
        fields.host.trim() !== "" &&
        fields.port != null &&
        fields.database.trim() !== "" &&
        fields.username.trim() !== "" &&
        fields.password.trim() !== ""
    );
}

function warnAboutDroppedKeywords(droppedKeywords: string[]) {
    if (droppedKeywords.length === 0) {
        return;
    }

    toast.warning("Some connection string keywords were dropped", {
        description: `The connection details cannot express ${droppedKeywords.join(", ")}.`,
    });
}
