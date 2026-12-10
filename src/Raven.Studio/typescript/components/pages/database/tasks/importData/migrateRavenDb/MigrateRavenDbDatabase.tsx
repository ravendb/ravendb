import React, { useMemo, useState } from "react";
import { FieldErrors, FormProvider, useForm, useFormContext, useWatch } from "react-hook-form";
import Alert from "react-bootstrap/Alert";
import Button from "react-bootstrap/Button";
import classNames from "classnames";
import { Icon } from "components/common/Icon";
import FeatureNotAvailable from "components/common/FeatureNotAvailable";
import { AccessPopover } from "components/common/AccessPopover";
import { useAppUrls } from "components/hooks/useAppUrls";
import { useStudioTranslation } from "components/hooks/useStudioTranslation";
import { StudioTrans } from "components/common/i18n/StudioTrans";
import { useAppSelector } from "components/store";
import { databaseSelectors } from "components/common/shell/databaseSliceSelectors";
import { accessManagerSelectors } from "components/common/shell/accessManagerSliceSelectors";
import ImportPageLayout from "components/pages/database/tasks/importData/shared/ImportPageLayout";
import ImportSection from "components/pages/database/tasks/importData/shared/ImportSection";
import ImportResultModal from "components/pages/database/tasks/importData/shared/ImportResultModal";
import DocumentsToImportCard from "components/pages/database/tasks/importData/shared/DocumentsToImportCard";
import ConfigurationToImportSection from "components/pages/database/tasks/importData/shared/ConfigurationToImportSection";
import { getItemsToWarnAbout } from "components/pages/database/tasks/importData/shared/importOptionsUtils";
import TransformScriptCard from "components/pages/database/tasks/importData/shared/TransformScriptCard";
import { useImportPageScroll } from "components/pages/database/tasks/importData/shared/useImportPageScroll";
import { useHasExistingData } from "components/pages/database/tasks/importData/shared/useHasExistingData";
import {
    getFirstErrorPath,
    getSectionIdForErrorPath,
} from "components/pages/database/tasks/importData/shared/importNav";
import {
    ImportRestrictionsProvider,
    useImportRestrictions,
} from "components/pages/database/tasks/importData/shared/useImportRestrictions";
import {
    useImportOptionsFormSync,
    withRestrictedDefaults,
} from "components/pages/database/tasks/importData/shared/useImportOptionsFormSync";
import {
    MigrateRavenDbFormData,
    MigrateRavenDbValidationContext,
    migrateRavenDbYupResolver,
} from "components/pages/database/tasks/importData/migrateRavenDb/migrateRavenDbValidation";
import {
    getDefaultMigrateFormData,
    hasAnyMigrateInclude,
} from "components/pages/database/tasks/importData/migrateRavenDb/migrateRavenDbUtils";
import {
    getEffectiveAuthenticationMethod,
    getUnsupportedVersionReason,
    getVersionRestrictions,
    getVisibleDocumentToggles,
    isLegacyVersion,
} from "components/pages/database/tasks/importData/migrateRavenDb/migrateVersionSupport";
import {
    RemoteServerInfo,
    useRemoteServerInfo,
} from "components/pages/database/tasks/importData/migrateRavenDb/useRemoteServerInfo";
import {
    useMigrateOperation,
    useMigrateRestrictedKeys,
} from "components/pages/database/tasks/importData/migrateRavenDb/useMigrateOperation";
import {
    ERROR_FIELD_TARGETS,
    SECTION_NAV,
    SELECT_SERVER_SECTION,
} from "components/pages/database/tasks/importData/migrateRavenDb/migrateRavenDbNav";
import SelectServerSection from "components/pages/database/tasks/importData/migrateRavenDb/SelectServerSection";

export default function MigrateRavenDbDatabase() {
    const isSharded = useAppSelector(databaseSelectors.activeDatabase)?.isSharded;

    if (isSharded) {
        return (
            <FeatureNotAvailable>
                <span>
                    <StudioTrans
                        ns="importData"
                        i18nKey="migrate.shardedNotAvailable"
                        components={{ icon: <Icon icon="sharding" color="shard" margin="m-0" /> }}
                    />
                </span>
            </FeatureNotAvailable>
        );
    }

    return (
        <ImportRestrictionsProvider>
            <MigrateRavenDbForm />
        </ImportRestrictionsProvider>
    );
}

function MigrateRavenDbForm() {
    const isAdminAccessOrAbove = useAppSelector(accessManagerSelectors.getHasDatabaseAdminAccess)();
    const canDetect = useAppSelector(accessManagerSelectors.isOperatorOrAbove);
    const restrictions = useImportRestrictions();
    const [validationContext, setValidationContext] = useState<MigrateRavenDbValidationContext>({
        isRavenFsImport: false,
        effectiveAuthenticationMethod: "none",
    });

    const form = useForm<MigrateRavenDbFormData, MigrateRavenDbValidationContext>({
        resolver: migrateRavenDbYupResolver,
        mode: "onChange",
        context: validationContext,
        defaultValues: withRestrictedDefaults(getDefaultMigrateFormData(isAdminAccessOrAbove), restrictions),
    });
    const { control } = form;

    const serverInfo = useRemoteServerInfo(control, canDetect);
    const { version } = serverInfo;
    const isLegacy = !!version && isLegacyVersion(version);
    const [isImportRavenFs, authenticationMethod] = useWatch({
        control,
        name: ["server.isImportRavenFs", "server.authenticationMethod"],
    });
    const isRavenFsImport = isLegacy && isImportRavenFs;
    const effectiveAuthenticationMethod = getEffectiveAuthenticationMethod(authenticationMethod, version);
    // the context depends on the detected version, which needs the form's control, so it is stored after useForm
    if (
        validationContext.isRavenFsImport !== isRavenFsImport ||
        validationContext.effectiveAuthenticationMethod !== effectiveAuthenticationMethod
    ) {
        setValidationContext({ isRavenFsImport, effectiveAuthenticationMethod });
    }

    const versionRestrictions = useMemo(() => getVersionRestrictions(version), [version]);

    return (
        <FormProvider {...form}>
            <ImportRestrictionsProvider overrides={versionRestrictions}>
                <MigrateRavenDbContent
                    serverInfo={serverInfo}
                    canDetect={canDetect}
                    isRavenFsImport={isRavenFsImport}
                />
            </ImportRestrictionsProvider>
        </FormProvider>
    );
}

interface MigrateRavenDbContentProps {
    serverInfo: RemoteServerInfo;
    canDetect: boolean;
    isRavenFsImport: boolean;
}

function MigrateRavenDbContent({ serverInfo, canDetect, isRavenFsImport }: MigrateRavenDbContentProps) {
    const t = useStudioTranslation("importData");
    const { forCurrentDatabase } = useAppUrls();
    const form = useFormContext<MigrateRavenDbFormData>();
    const { control, handleSubmit, formState } = form;
    const restrictedKeys = useMigrateRestrictedKeys();
    const { migrate, operationState, isResultModalOpen, closeResultModal, abortOperation } = useMigrateOperation();
    const hasExistingData = useHasExistingData();

    useImportOptionsFormSync(form, getDefaultMigrateFormData);

    const { version, error, isAuthorized } = serverInfo;
    const [server, documents, configuration] = useWatch({ control, name: ["server", "documents", "configuration"] });
    const isLegacy = !!version && isLegacyVersion(version);
    const navItems = isRavenFsImport ? [SELECT_SERVER_SECTION] : SECTION_NAV;
    const scroll = useImportPageScroll(navItems);

    const isSourceSelected = !!version && !!server.databaseName;
    const hasInclude =
        !isSourceSelected || hasAnyMigrateInclude({ server, documents, configuration }, version, restrictedKeys);
    const itemsToWarnAbout = getItemsToWarnAbout({ documents });
    const isUnauthorizedLegacy = isLegacy && !isAuthorized;
    const canMigrate =
        isSourceSelected &&
        !serverInfo.isLoading &&
        !error &&
        !isUnauthorizedLegacy &&
        hasInclude &&
        !formState.isSubmitting;

    const onInvalidSubmit = (errors: FieldErrors<MigrateRavenDbFormData>) => {
        const sectionId = getSectionIdForErrorPath(getFirstErrorPath(errors) ?? "", ERROR_FIELD_TARGETS);
        if (sectionId) {
            scroll.selectSection(sectionId);
        }
    };

    return (
        <>
            <ImportPageLayout
                title={t("migrate.title")}
                icon="import-database"
                backUrl={forCurrentDatabase.importDataOptionsUrl()}
                navItems={navItems}
                scroll={scroll}
                alert={
                    hasExistingData && (
                        <Alert variant="warning" className="w-50">
                            <Icon icon="warning" color="warning" /> {t("migrate.overwriteNote")}
                        </Alert>
                    )
                }
                actions={
                    <AccessPopover accessRequired="DatabaseAdmin">
                        <Button
                            variant="primary"
                            className="rounded-pill"
                            disabled={!canMigrate}
                            onClick={handleSubmit((data) => migrate(data, version), onInvalidSubmit)}
                        >
                            <Icon icon="import-database" /> {t("migrate.migrateButton")}
                        </Button>
                    </AccessPopover>
                }
                banner={
                    !hasInclude && (
                        <Alert variant="warning" className="mb-2">
                            {t("includeRequired")}
                        </Alert>
                    )
                }
            >
                <SelectServerSection serverInfo={serverInfo} canDetect={canDetect} />
                {!isRavenFsImport && (
                    <fieldset
                        disabled={!isSourceSelected}
                        className={classNames({ "item-disabled": !isSourceSelected })}
                    >
                        <ImportSection<MigrateRavenDbFormData> id="data-to-import" title={t("sections.dataToImport")}>
                            <DocumentsToImportCard visibleToggles={getVisibleDocumentToggles(version)}>
                                {itemsToWarnAbout.length > 0 && (
                                    <Alert variant="warning" className="mt-3 mb-0">
                                        <Icon icon="warning" color="warning" />{" "}
                                        {t("migrate.itemsWithoutDocuments", { items: itemsToWarnAbout.join(", ") })}
                                    </Alert>
                                )}
                            </DocumentsToImportCard>
                        </ImportSection>
                        <ConfigurationToImportSection
                            unsupportedReason={isLegacy ? getUnsupportedVersionReason(version) : undefined}
                        />
                        <ImportSection<MigrateRavenDbFormData>
                            id="import-processing"
                            title={t("sections.importProcessing")}
                            errorPaths={["processing.transformScript"]}
                        >
                            <TransformScriptCard />
                        </ImportSection>
                    </fieldset>
                )}
            </ImportPageLayout>
            {isResultModalOpen && operationState && (
                <ImportResultModal
                    title={t("resultModal.title", { context: "migration" })}
                    progress={operationState.progress}
                    error={operationState.error}
                    status={operationState.status}
                    startTime={operationState.startTime}
                    endTime={operationState.endTime}
                    onClose={closeResultModal}
                    onAbort={abortOperation}
                />
            )}
        </>
    );
}
