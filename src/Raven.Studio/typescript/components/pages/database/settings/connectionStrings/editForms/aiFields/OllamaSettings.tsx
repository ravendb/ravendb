import { FlexGrow } from "components/common/FlexGrow";
import { FormInput, FormLabel, FormSelect, FormSelectAutocomplete } from "components/common/Form";
import { Icon } from "components/common/Icon";
import {
    ConnectionFormData,
    AiConnection,
} from "components/pages/database/settings/connectionStrings/connectionStringsTypes";
import { useFormContext, useWatch } from "react-hook-form";
import { useServices } from "components/hooks/useServices";
import { useAppSelector } from "components/store";
import { databaseSelectors } from "components/common/shell/databaseSliceSelectors";
import { connectionStringSelectors } from "components/pages/database/settings/connectionStrings/store/connectionStringsSlice";
import { useAsyncCallback } from "react-async-hook";
import ButtonWithSpinner from "components/common/ButtonWithSpinner";
import ConnectionTestResult from "components/common/connectionTests/ConnectionTestResult";
import PopoverWithHoverWrapper from "components/common/PopoverWithHoverWrapper";
import EmbeddingsMaxConcurrentBatches from "./EmbeddingsMaxConcurrentBatchesField";
import { SelectOption } from "components/common/select/Select";
import { useAsyncDebounce } from "components/hooks/useAsyncDebounce";
import TemperatureField from "./TemperatureField";
import PromptCacheField from "./PromptCacheField";
import OptionalLabel from "components/common/OptionalLabel";
import ChatApiField from "./ChatApiField";
import ReasoningEffortField from "./ReasoningEffortField";

type FormData = ConnectionFormData<AiConnection>;

export default function OllamaSettings({ isUsedByAnyTask }: { isUsedByAnyTask: boolean }) {
    const { control, trigger } = useFormContext<FormData>();
    const { tasksService } = useServices();
    const databaseName = useAppSelector(databaseSelectors.activeDatabaseName);
    const isServerWide = useAppSelector(connectionStringSelectors.isServerWide);

    const formValues = useWatch({ control });

    const asyncTest = useAsyncCallback(async () => {
        const isValid = await trigger("ollamaSettings");
        if (!isValid) {
            return;
        }

        const settings = {
            Model: formValues.ollamaSettings.model,
            Uri: formValues.ollamaSettings.uri,
            Think: formValues.ollamaSettings.think,
            Temperature: formValues.ollamaSettings.isSetTemperature ? formValues.ollamaSettings.temperature : null,
            ApiKey: formValues.modelType === "Chat" ? formValues.ollamaSettings.apiKey?.trim() : null,
            ReasoningEffort: formValues.modelType === "Chat" ? formValues.ollamaSettings.reasoningEffort : null,
            ChatApi: formValues.modelType === "Chat" ? formValues.ollamaSettings.chatApi : null,
            EnablePromptCache: formValues.ollamaSettings.enablePromptCache,
        };
        return isServerWide
            ? tasksService.testServerWideAiConnectionString("Ollama", formValues.modelType, settings)
            : tasksService.testAiConnectionString(databaseName, "Ollama", formValues.modelType, settings);
    });

    const asyncGetModelOptions = useAsyncDebounce(
        async () => {
            const uri = formValues.ollamaSettings.uri?.trim() ?? "";
            const apiKey = formValues.modelType === "Chat" ? formValues.ollamaSettings.apiKey?.trim() : null;

            if (!uri) {
                return [];
            }

            const dto: AiModelsRequestDto = {
                ConnectorType: "Ollama",
                OllamaSettings: {
                    Uri: uri,
                    Think: formValues.ollamaSettings.think,
                    ApiKey: apiKey,
                },
            };

            try {
                const result = await tasksService.getAiModels(dto);
                return [...result].sort().map((x) => ({ label: x, value: x }) satisfies SelectOption);
            } catch {
                return [];
            }
        },
        [
            formValues.ollamaSettings.uri,
            formValues.ollamaSettings.think,
            formValues.ollamaSettings.apiKey,
            formValues.modelType,
        ],
        300
    );

    return (
        <>
            <div className="mb-2">
                <FormLabel>
                    URI
                    <PopoverWithHoverWrapper message="The Ollama API URI to use.">
                        <Icon icon="info" color="info" id="uri" margin="ms-1" />
                    </PopoverWithHoverWrapper>
                </FormLabel>
                <FormInput control={control} name="ollamaSettings.uri" type="text" />
            </div>
            {formValues.modelType === "Chat" && (
                <div className="mb-2">
                    <FormLabel>
                        API Key <OptionalLabel />
                        <PopoverWithHoverWrapper
                            message={
                                "Enter an API key if your Ollama endpoint requires authentication. " +
                                "RavenDB sends it as a bearer token for chat requests and when fetching " +
                                "available models. Leave this field empty for a standard local Ollama server."
                            }
                        >
                            <Icon icon="info" color="info" id="apiKey" margin="ms-1" />
                        </PopoverWithHoverWrapper>
                    </FormLabel>
                    <FormInput control={control} name="ollamaSettings.apiKey" type="password" passwordPreview />
                </div>
            )}
            <div className="mb-2">
                <FormLabel>
                    Model
                    <PopoverWithHoverWrapper message="The Ollama model to use.">
                        <Icon icon="info" color="info" id="model" margin="ms-1" />
                    </PopoverWithHoverWrapper>
                </FormLabel>
                <FormSelectAutocomplete
                    control={control}
                    name="ollamaSettings.model"
                    isDisabled={isUsedByAnyTask}
                    placeholder="Select a model or enter a new one (provide URI to see available models)"
                    options={asyncGetModelOptions.result ?? []}
                    isLoading={asyncGetModelOptions.loading}
                />
            </div>
            <ChatApiField baseName="ollamaSettings" defaultDescription="Uses Chat Completions." />

            {formValues.modelType === "Chat" && (
                <div className="mb-2">
                    <FormLabel>
                        Thinking mode
                        <PopoverWithHoverWrapper
                            message={
                                <>
                                    Controls whether RavenDB asks Ollama to turn thinking on or off. Takes effect only
                                    when Chat API is set to Responses, on Ollama versions that support it.
                                    <ul className="mb-1">
                                        <li className="mt-1">
                                            <strong>Enabled</strong>
                                            <br />
                                            Request thinking for models that support it.
                                        </li>
                                        <li className="mt-1">
                                            <strong>Disabled</strong>
                                            <br />
                                            Request that thinking be turned off. Models that always think use their
                                            lowest supported level.
                                        </li>
                                        <li className="mt-1">
                                            <strong>Default</strong>
                                            <br />
                                            Leave Thinking mode unset. If Reasoning effort is also empty, Ollama uses
                                            the model default.
                                        </li>
                                    </ul>
                                    <p>
                                        To choose a specific reasoning level, leave Thinking mode set to Default and set
                                        Reasoning effort. With Responses, Enabled and Disabled take precedence over
                                        Reasoning effort. With Chat Completions, use Reasoning effort to control
                                        thinking.
                                    </p>
                                </>
                            }
                        >
                            <Icon icon="info" color="info" margin="ms-1" />
                        </PopoverWithHoverWrapper>
                    </FormLabel>
                    <FormSelect control={control} name="ollamaSettings.think" options={thinkOptions} />
                </div>
            )}
            <ReasoningEffortField baseName="ollamaSettings" />
            <PromptCacheField baseName="ollamaSettings" serverDefaultValue={true} />
            <TemperatureField baseName="ollamaSettings" />
            {formValues.modelType === "TextEmbeddings" && <EmbeddingsMaxConcurrentBatches baseName="ollamaSettings" />}
            <div className="d-flex mb-2">
                <FlexGrow />
                <ButtonWithSpinner
                    variant="secondary"
                    icon="rocket"
                    onClick={asyncTest.execute}
                    isSpinning={asyncTest.loading}
                >
                    Test connection
                </ButtonWithSpinner>
            </div>
            {asyncTest.result && <ConnectionTestResult testResult={asyncTest.result} />}
        </>
    );
}

const thinkOptions: SelectOption<boolean>[] = [
    { label: "Default", value: null },
    { label: "Enabled", value: true },
    { label: "Disabled", value: false },
];
