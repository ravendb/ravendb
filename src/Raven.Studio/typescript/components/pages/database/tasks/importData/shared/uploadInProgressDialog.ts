import { createTranslator } from "common/i18n/i18n";
import viewHelpers = require("common/helpers/view/viewHelpers");

export function uploadInProgressDialog(): JQueryDeferred<confirmDialogResult> {
    const t = createTranslator("importData");
    const result = $.Deferred<confirmDialogResult>();

    viewHelpers
        .confirmationMessage(t("uploadInProgressTitle"), t("uploadInProgressMessage"), {
            buttons: [t("ok")],
        })
        .always(() => result.resolve({ can: false }));

    return result;
}
