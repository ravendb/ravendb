import { FormLabel, FormSelect } from "components/common/Form";
import { Icon } from "components/common/Icon";
import PopoverWithHoverWrapper from "components/common/PopoverWithHoverWrapper";
import { SelectOption } from "components/common/select/Select";
import {
    ConnectionFormData,
    AiConnection,
    OpenAiChatApiConnectorSettings,
} from "components/pages/database/settings/connectionStrings/connectionStringsTypes";
import { ReactNode } from "react";
import { FieldPath, useFormContext, useWatch } from "react-hook-form";

type FormData = ConnectionFormData<AiConnection>;
type OpenAiChatApiType = Raven.Client.Documents.Operations.AI.OpenAiChatApiType;

interface ChatApiFieldProps {
    baseName: OpenAiChatApiConnectorSettings;
    defaultDescription: ReactNode;
}

export default function ChatApiField({ baseName, defaultDescription }: ChatApiFieldProps) {
    const { control } = useFormContext<FormData>();

    const modelType = useWatch({ control, name: "modelType" });

    if (modelType !== "Chat") {
        return null;
    }

    const fieldName = `${baseName}.chatApi` satisfies FieldPath<FormData>;

    return (
        <div className="mb-2">
            <FormLabel>
                Chat API
                <PopoverWithHoverWrapper
                    message={
                        <>
                            The API RavenDB uses for chat requests:
                            <ul className="mb-0">
                                <li className="mt-1">
                                    <strong>Default:</strong> {defaultDescription}
                                </li>
                                <li className="mt-1">
                                    <strong>Responses:</strong> Uses the <code>/responses</code> API. Supported
                                    reasoning models can use the configured reasoning effort while calling tools.
                                </li>
                                <li className="mt-1">
                                    <strong>Chat Completions:</strong> Uses the <code>/chat/completions</code> API,
                                    which most OpenAI-compatible providers support.{" "}
                                    {baseName === "openAiSettings" && (
                                        <>
                                            With GPT-5.4 or later, RavenDB always sends <code>none</code> as the
                                            reasoning effort, regardless of the Reasoning effort setting.
                                        </>
                                    )}
                                </li>
                            </ul>
                        </>
                    }
                >
                    <Icon icon="info" color="info" margin="ms-1" />
                </PopoverWithHoverWrapper>
            </FormLabel>
            <FormSelect control={control} name={fieldName} options={CHAT_API_OPTIONS} />
        </div>
    );
}

const CHAT_API_OPTIONS: SelectOption<OpenAiChatApiType>[] = [
    { label: "Default", value: null },
    { label: "Responses", value: "Responses" },
    { label: "Chat Completions", value: "ChatCompletions" },
];
