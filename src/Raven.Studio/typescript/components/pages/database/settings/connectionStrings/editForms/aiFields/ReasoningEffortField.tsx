import { FormLabel, FormSelectAutocomplete } from "components/common/Form";
import { Icon } from "components/common/Icon";
import OptionalLabel from "components/common/OptionalLabel";
import PopoverWithHoverWrapper from "components/common/PopoverWithHoverWrapper";
import { SelectOption } from "components/common/select/Select";
import { ConditionalPopover } from "components/common/ConditionalPopover";
import {
    ConnectionFormData,
    AiConnection,
    OpenAiChatApiConnectorSettings,
} from "components/pages/database/settings/connectionStrings/connectionStringsTypes";
import { FieldPath, useFormContext, useWatch } from "react-hook-form";

type FormData = ConnectionFormData<AiConnection>;

interface ReasoningEffortFieldProps {
    baseName: OpenAiChatApiConnectorSettings;
}

export default function ReasoningEffortField({ baseName }: ReasoningEffortFieldProps) {
    const { control } = useFormContext<FormData>();

    const modelType = useWatch({ control, name: "modelType" });
    const chatApi = useWatch({ control, name: `${baseName}.chatApi` });

    if (modelType !== "Chat") {
        return null;
    }

    const fieldName = `${baseName}.reasoningEffort` satisfies FieldPath<FormData>;
    const isIgnoredByAzureChatCompletions = baseName === "azureOpenAiSettings" && chatApi === "ChatCompletions";

    return (
        <div className="mb-2">
            <FormLabel>
                Reasoning effort <OptionalLabel />
                <PopoverWithHoverWrapper
                    message={
                        <>
                            <p>
                                Controls how much reasoning a supported model performs. Lower effort can speed up
                                responses. Higher effort can improve results on complex tasks.
                            </p>
                            <p>
                                Supported values depend on the provider and model. RavenDB does not validate the value.
                            </p>
                            {baseName === "azureOpenAiSettings" && (
                                <p>
                                    For Azure OpenAI, RavenDB sends the reasoning effort only when using the Responses
                                    API.
                                </p>
                            )}
                            <p className="mb-0">
                                If you leave this field empty, RavenDB omits the reasoning effort from the request.{" "}
                                {baseName === "openAiSettings" && (
                                    <>
                                        However, with Chat Completions and GPT-5.4 or later, RavenDB always sends{" "}
                                        <code>none</code>, regardless of this field.
                                    </>
                                )}
                            </p>
                        </>
                    }
                >
                    <Icon icon="info" color="info" margin="ms-1" />
                </PopoverWithHoverWrapper>
            </FormLabel>
            <ConditionalPopover
                className="w-100"
                conditions={{
                    isActive: isIgnoredByAzureChatCompletions,
                    message: "For Azure OpenAI, RavenDB sends the reasoning effort only when using the Responses API.",
                }}
            >
                <FormSelectAutocomplete
                    control={control}
                    name={fieldName}
                    placeholder="Select or enter a reasoning effort"
                    options={REASONING_EFFORT_OPTIONS}
                    isClearable
                    isDisabled={isIgnoredByAzureChatCompletions}
                />
            </ConditionalPopover>
        </div>
    );
}

const REASONING_EFFORT_OPTIONS: SelectOption[] = ["none", "minimal", "low", "medium", "high", "xhigh", "max"].map(
    (x) => ({ label: x, value: x })
);
