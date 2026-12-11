import React, { ClipboardEvent, useEffect, useState } from "react";
import { useForm, useFormContext, useFormState, useWatch } from "react-hook-form";
import { yupResolver } from "@hookform/resolvers/yup";
import * as yup from "yup";
import Button from "react-bootstrap/Button";
import InputGroup from "react-bootstrap/InputGroup";
import { Icon } from "components/common/Icon";
import { Switch } from "components/common/Checkbox";
import { FormInput } from "components/common/Form";
import InnerForm from "components/common/InnerForm";
import { useStudioTranslation } from "components/hooks/useStudioTranslation";
import { createTranslator } from "common/i18n/i18n";
import { ImportFromFileFormData } from "../importFromFileValidation";

export default function CollectionsToImportPicker() {
    const t = useStudioTranslation("importData");
    const { control: importControl, setValue, getValues } = useFormContext<ImportFromFileFormData>();

    const includedCollections = useWatch({ control: importControl, name: "collections.includedCollections" }) ?? [];

    const [manualCollections, setManualCollections] = useState<string[]>(
        () => getValues("collections.includedCollections") ?? []
    );
    const [addedCount, setAddedCount] = useState(0);

    const addCollectionForm = useForm({
        resolver: yupResolver(addCollectionSchema),
        defaultValues: { collectionName: "" },
    });
    const {
        control: addControl,
        handleSubmit,
        setValue: setAddValue,
        setError,
        clearErrors,
        setFocus,
    } = addCollectionForm;

    const areAllSelected =
        manualCollections.length > 0 && manualCollections.every((name) => includedCollections.includes(name));

    const setIncludedCollections = (names: string[]) =>
        setValue("collections.includedCollections", names, { shouldDirty: true });

    const addCollections = ({ collectionName }: AddCollectionFormData) => {
        const names = parseCollectionNames(collectionName);
        const added = names.filter((name) => !containsIgnoreCase(manualCollections, name));
        const duplicates = names.filter((name) => containsIgnoreCase(manualCollections, name));

        setManualCollections([...manualCollections, ...added]);
        setIncludedCollections([...(getValues("collections.includedCollections") ?? []), ...added]);
        setAddedCount((prev) => prev + 1);
        setAddValue("collectionName", duplicates.join(", "));
        clearErrors("collectionName");

        if (duplicates.length > 0) {
            setError("collectionName", {
                message: t("importFile.collections.alreadyOnList", {
                    names: duplicates.map((x) => `"${x}"`).join(", "),
                    count: duplicates.length,
                }),
            });
        }
    };

    const pasteLinesAsCommaList = (e: ClipboardEvent<HTMLInputElement>) => {
        const pasted = e.clipboardData.getData("text");
        if (!/[\r\n]/.test(pasted)) {
            return;
        }

        e.preventDefault();
        const input = e.currentTarget;
        const before = input.value.slice(0, input.selectionStart ?? input.value.length);
        const after = input.value.slice(input.selectionEnd ?? input.value.length);

        setAddValue(
            "collectionName",
            [before, splitNames(pasted).join(", "), after].filter((x) => x.trim()).join(", "),
            { shouldValidate: true }
        );
    };

    // a disabled input ignores focus(), so wait until the add form has finished submitting
    const { isSubmitting: isAddSubmitting } = useFormState({ control: addControl });

    useEffect(() => {
        if (isAddSubmitting) {
            return;
        }

        setFocus("collectionName");
    }, [addedCount, isAddSubmitting, setFocus]);

    const removeCollection = (name: string) => {
        setManualCollections((prev) => prev.filter((x) => x !== name));
        setIncludedCollections(includedCollections.filter((x) => x !== name));
    };

    const toggleCollection = (name: string, include: boolean) => {
        if (!include) {
            setIncludedCollections(includedCollections.filter((x) => x !== name));
            return;
        }

        setIncludedCollections([...includedCollections, name]);
    };

    const toggleAll = () => {
        setIncludedCollections(areAllSelected ? [] : [...manualCollections]);
    };

    return (
        <div className="mt-4">
            <InnerForm onSubmit={handleSubmit(addCollections)} className="mb-3">
                <InputGroup>
                    <FormInput
                        type="text"
                        control={addControl}
                        name="collectionName"
                        placeholder={t("importFile.collections.inputPlaceholder")}
                        aria-label={t("importFile.collections.inputLabel")}
                        onPaste={pasteLinesAsCommaList}
                    />
                    <Button variant="secondary" className="text-nowrap" onClick={handleSubmit(addCollections)}>
                        <Icon icon="plus" /> {t("importFile.collections.add")}
                    </Button>
                </InputGroup>
            </InnerForm>
            <div className="import-list-header mb-2">
                <span className="flex-grow-1 fw-semibold">{t("importFile.collections.collectionName")}</span>
                <div className="d-flex align-items-center gap-2">
                    <span>{t("toggleAll", { context: "select" })}</span>
                    <Switch
                        id="select-all-collections"
                        className="m-0"
                        color="primary"
                        disabled={manualCollections.length === 0}
                        selected={areAllSelected}
                        toggleSelection={toggleAll}
                    />
                </div>
            </div>
            <div className="import-collections-list">
                {manualCollections.length === 0 && (
                    <div className="import-list-item text-muted">{t("importFile.collections.empty")}</div>
                )}
                {manualCollections.map((name) => (
                    <div key={name} className="import-list-item">
                        <Switch
                            id={`import-collection-${encodeURIComponent(name)}`}
                            color="primary"
                            selected={includedCollections.includes(name)}
                            toggleSelection={(e) => toggleCollection(name, e.target.checked)}
                            title={name}
                        >
                            {name}
                        </Switch>
                        <Button
                            variant="link"
                            size="sm"
                            className="p-0 text-danger"
                            title={t("importFile.collections.remove")}
                            onClick={() => removeCollection(name)}
                        >
                            <Icon icon="trash" margin="m-0" />
                        </Button>
                    </div>
                ))}
            </div>
        </div>
    );
}

interface AddCollectionFormData {
    collectionName: string;
}

const splitNames = (text: string) =>
    text
        .split(/[,\r\n]+/)
        .map((x) => x.trim())
        .filter(Boolean);

const containsIgnoreCase = (names: string[], name: string) => names.some((x) => x.toLowerCase() === name.toLowerCase());

const parseCollectionNames = (text: string) =>
    splitNames(text).reduce<string[]>(
        (unique, name) => (containsIgnoreCase(unique, name) ? unique : [...unique, name]),
        []
    );

const addCollectionSchema = yup.object({
    collectionName: yup.string().test(
        "required",
        () => createTranslator("importData")("importFile.collections.nameRequired"),
        (value) => parseCollectionNames(value ?? "").length > 0
    ),
});
