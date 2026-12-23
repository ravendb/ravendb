import { AutoMockService, MockedValue } from "./AutoMockService";
import TasksService from "components/services/TasksService";
import OngoingTasksResult = Raven.Server.Web.System.OngoingTasksResult;
import { TasksStubs } from "test/stubs/TasksStubs";
import EtlTaskProgress = Raven.Server.Documents.ETL.Stats.EtlTaskProgress;
import GetPeriodicBackupStatusOperationResult = Raven.Client.Documents.Operations.Backups.GetPeriodicBackupStatusOperationResult;
import PeriodicBackupStatus = Raven.Client.Documents.Operations.Backups.PeriodicBackupStatus;
import collectionsStats = require("models/database/documents/collectionsStats");
import { DatabasesStubs } from "test/stubs/DatabasesStubs";
import { SharedStubs } from "test/stubs/SharedStubs";
import ReplicationTaskProgress = Raven.Server.Documents.Replication.Stats.ReplicationTaskProgress;
import InternalReplicationTaskProgress = Raven.Server.Documents.Replication.Stats.InternalReplicationTaskProgress;
import { mockJQueryError } from "test/mocks/utils";
import { ServerWideConnectionStringDto } from "components/pages/database/settings/connectionStrings/store/connectionStringsMapsFromDto";
import TaskErrors = Raven.Server.Documents.TasksErrors.TaskErrors;
import EtlTaskStats = Raven.Server.Documents.ETL.Stats.EtlTaskStats;
import OngoingTaskPullReplicationAsHub = Raven.Client.Documents.Operations.OngoingTasks.OngoingTaskPullReplicationAsHub;
import CdcTestResult = Raven.Client.Documents.Operations.CdcSink.Test.CdcTestResult;
import BuildInfoWithResourceNames = Raven.Server.Smuggler.Migration.BuildInfoWithResourceNames;

function handlerIdForLocation(handlerId: string, location: databaseLocationSpecifier) {
    return [handlerId, location.nodeTag, location.shardNumber].filter((x) => x != null).join("-");
}

function withLocationSpecificHubHandlerIds(dto: OngoingTasksResult, location: databaseLocationSpecifier) {
    const result = structuredClone(dto);
    result.OngoingTasks.forEach((task) => {
        if (task.TaskType === "PullReplicationAsHub") {
            const hub = task as OngoingTaskPullReplicationAsHub;
            hub.HandlerId = handlerIdForLocation(hub.HandlerId, location);
        }
    });
    return result;
}

function withLocationSpecificProgressHandlerIds(
    dto: resultsDto<ReplicationTaskProgress>,
    location: databaseLocationSpecifier
) {
    const result = structuredClone(dto);
    result.Results.forEach((taskProgress) => {
        taskProgress.ProcessesProgress.forEach((processProgress) => {
            if (processProgress.HandlerId) {
                processProgress.HandlerId = handlerIdForLocation(processProgress.HandlerId, location);
            }
        });
    });
    return result;
}

export default class MockTasksService extends AutoMockService<TasksService> {
    constructor() {
        super(new TasksService());
    }

    withGetTasks(dto?: MockedValue<OngoingTasksResult>) {
        const mockedValue = this.createValue(dto, TasksStubs.getTasksList());
        return this.mocks.getOngoingTasks.mockImplementation(async (_, location) =>
            withLocationSpecificHubHandlerIds(mockedValue, location)
        );
    }

    withImportDatabaseFromFile() {
        this.mocks.validateSmugglerOptions.mockResolvedValue(undefined);
        this.mocks.getNextOperationId.mockResolvedValue(1234);
        this.mocks.getDatabaseForStudio.mockResolvedValue({
            ...DatabasesStubs.nonShardedSingleNodeDatabaseDto(),
            HasRevisionsConfiguration: true,
        });

        this.mocks.importDatabaseFromFile.mockImplementation(
            async (
                _db: unknown,
                operationId: number,
                _file: unknown,
                _dto: unknown,
                onUploadProgress: (percentComplete: number) => void
            ) => {
                onUploadProgress(100);
                return { OperationId: operationId };
            }
        );
    }

    withImportCollectionFromCsv() {
        this.mocks.getNextOperationId.mockResolvedValue(1234);

        this.mocks.importCollectionFromCsv.mockImplementation(
            async (
                _db: unknown,
                operationId: number,
                _file: unknown,
                _collectionName: unknown,
                _csvConfig: unknown,
                onUploadProgress: (percentComplete: number) => void
            ) => {
                onUploadProgress(100);
                return { OperationId: operationId };
            }
        );
    }

    withMigrateRavenDb(opts?: {
        buildInfo?: Partial<BuildInfoWithResourceNames>;
        buildInfoError?: string;
        serverUrls?: string[];
    }) {
        this.mocks.getMigratedServerUrls.mockResolvedValue({
            List: opts?.serverUrls ?? ["http://raven-old-1:8080", "https://raven-old-2:8080"],
        });

        this.mocks.getRemoteServerBuildInfo.mockImplementation(async () => {
            if (opts?.buildInfoError) {
                throw mockJQueryError(opts.buildInfoError);
            }
            return { ...TasksStubs.remoteServerBuildInfo(), ...opts?.buildInfo };
        });

        this.mocks.migrateRavenDbDatabase.mockResolvedValue({ OperationId: 1234 });
    }

    withGetTasksPerLocation(
        customize: (dto: OngoingTasksResult, location: databaseLocationSpecifier) => void,
        shouldThrow?: (location: databaseLocationSpecifier) => boolean
    ) {
        return this.mocks.getOngoingTasks.mockImplementation(async (db, location) => {
            if (shouldThrow?.(location)) {
                throw mockJQueryError("This is error message");
            }
            const dto = TasksStubs.getTasksList();
            customize(dto, location);
            return withLocationSpecificHubHandlerIds(dto, location);
        });
    }

    withThrowingGetTasks(
        shouldThrow: (databaseName: string, location: databaseLocationSpecifier) => boolean,
        dto?: MockedValue<OngoingTasksResult>
    ) {
        const mockedValue = this.createValue(dto, TasksStubs.getTasksList());
        return this.mocks.getOngoingTasks.mockImplementation(async (db, location) => {
            if (shouldThrow(db, location)) {
                throw mockJQueryError("This is error message");
            } else {
                return withLocationSpecificHubHandlerIds(mockedValue, location);
            }
        });
    }

    withHangingGetTasks(
        shouldHang: (location: databaseLocationSpecifier) => boolean,
        dto?: MockedValue<OngoingTasksResult>
    ) {
        const mockedValue = this.createValue(dto, TasksStubs.getTasksList());
        return this.mocks.getOngoingTasks.mockImplementation((_, location) => {
            if (shouldHang(location)) {
                return new Promise<OngoingTasksResult>(() => {});
            }
            return Promise.resolve(withLocationSpecificHubHandlerIds(mockedValue, location));
        });
    }

    withGetEtlProgress(dto?: MockedValue<resultsDto<EtlTaskProgress>>) {
        return this.mockResolvedValue(this.mocks.getEtlProgress, dto, TasksStubs.getEtlTasksProgress());
    }

    withGetExternalReplicationProgress(dto?: MockedValue<resultsDto<ReplicationTaskProgress>>) {
        const mockedValue = this.createValue(dto, TasksStubs.getExternalReplicationTasksProgress());
        return this.mocks.getReplicationProgress.mockImplementation(async (_, location) =>
            withLocationSpecificProgressHandlerIds(mockedValue, location)
        );
    }

    withGetInternalReplicationProgress(dto?: MockedValue<resultsDto<InternalReplicationTaskProgress>>) {
        return this.mockResolvedValue(
            this.mocks.getInternalReplicationProgress,
            dto,
            TasksStubs.getInternalReplicationTasksProgress()
        );
    }

    withGetManualBackup(dto?: MockedValue<GetPeriodicBackupStatusOperationResult>) {
        return this.mockResolvedValue(this.mocks.getManualBackup, dto, TasksStubs.getManualBackup());
    }

    withGetPeriodicBackupStatus(dto?: MockedValue<PeriodicBackupStatus[]>) {
        return this.mockResolvedValue(this.mocks.getPeriodicBackupStatus, dto, [TasksStubs.getPeriodicBackupStatus()]);
    }

    withGetSubscriptionTaskInfo(
        dto?: MockedValue<Raven.Client.Documents.Operations.OngoingTasks.OngoingTaskSubscription>
    ) {
        return this.mockResolvedValue(this.mocks.getSubscriptionTaskInfo, dto, TasksStubs.getSubscription());
    }

    withGetCdcSinkTaskInfo(dto?: MockedValue<Raven.Client.Documents.Operations.OngoingTasks.OngoingTaskCdcSink>) {
        return this.mockResolvedValue(this.mocks.getCdcSinkTaskInfo, dto, TasksStubs.getCdcSink());
    }

    withGetSubscriptionConnectionDetails(
        dto?: MockedValue<Raven.Server.Documents.TcpHandlers.SubscriptionConnectionsDetails>
    ) {
        return this.mockResolvedValue(
            this.mocks.getSubscriptionConnectionDetails,
            dto,
            TasksStubs.subscriptionConnectionDetails()
        );
    }

    withGetSampleDataClasses(dto?: MockedValue<string>) {
        return this.mockResolvedValue(this.mocks.getSampleDataClasses, dto, TasksStubs.getSampleDataClasses());
    }

    withFetchCollectionsStats(dto?: MockedValue<Partial<collectionsStats>>) {
        return this.mockResolvedValue(this.mocks.fetchCollectionsStats, dto, TasksStubs.emptyCollectionsStats());
    }

    withConnectionStrings(dto?: Raven.Client.Documents.Operations.ConnectionStrings.GetConnectionStringsResult) {
        return this.mockResolvedValue(this.mocks.getConnectionStrings, dto, DatabasesStubs.connectionStrings());
    }

    withServerWideConnectionStrings(dto?: MockedValue<{ Results: ServerWideConnectionStringDto[] }>) {
        return this.mockResolvedValue(this.mocks.getServerWideConnectionStrings, dto, {
            Results: DatabasesStubs.serverWideConnectionStrings(),
        });
    }

    withTestClusterNodeConnection(dto?: Raven.Server.Web.System.NodeConnectionTestResult) {
        return this.mockResolvedValue(
            this.mocks.testClusterNodeConnection,
            dto,
            SharedStubs.nodeConnectionTestSuccessResult()
        );
    }

    withTestSqlConnectionString(dto?: Raven.Server.Web.System.NodeConnectionTestResult) {
        return this.mockResolvedValue(
            this.mocks.testSqlConnectionString,
            dto,
            SharedStubs.nodeConnectionTestSuccessResult()
        );
    }

    withTestCdcSink(dto?: Raven.Client.Documents.Operations.CdcSink.Test.TestCdcSinkMappingResult) {
        return this.mockResolvedValue(this.mocks.testCdcSink, dto, TasksStubs.testCdcSink());
    }

    withGetCdcSinkTaskSchema(dto?: MockedValue<Raven.Client.Documents.Operations.CdcSink.Schema.CdcSinkSourceSchema>) {
        return this.mockResolvedValue(this.mocks.getCdcSinkTaskSchema, dto, TasksStubs.cdcSinkTaskSchema());
    }

    withVerifyCdcSink(dto?: MockedValue<CdcTestResult>) {
        return this.mockResolvedValue(this.mocks.verifyCdcSink, dto, TasksStubs.verifyCdcSink());
    }

    withThrowingVerifyCdcSink() {
        this.mocks.verifyCdcSink.mockRejectedValue(new Error());
    }

    withTestSnowflakeConnectionString(dto?: Raven.Server.Web.System.NodeConnectionTestResult) {
        return this.mockResolvedValue(
            this.mocks.testSqlConnectionString,
            dto,
            SharedStubs.nodeConnectionTestSuccessResult()
        );
    }

    withTestKafkaServerConnection(dto?: Raven.Server.Web.System.NodeConnectionTestResult) {
        return this.mockResolvedValue(
            this.mocks.testKafkaServerConnection,
            dto,
            SharedStubs.nodeConnectionTestSuccessResult()
        );
    }

    withTestRabbitMqServerConnection(dto?: Raven.Server.Web.System.NodeConnectionTestResult) {
        return this.mockResolvedValue(
            this.mocks.testRabbitMqServerConnection,
            dto,
            SharedStubs.nodeConnectionTestSuccessResult()
        );
    }

    withTestAzureQueueStorageServerConnection(dto?: Raven.Server.Web.System.NodeConnectionTestResult) {
        return this.mockResolvedValue(
            this.mocks.testAzureQueueStorageServerConnection,
            dto,
            SharedStubs.nodeConnectionTestSuccessResult()
        );
    }

    withTestAmazonSqsServerConnection(dto?: Raven.Server.Web.System.NodeConnectionTestResult) {
        return this.mockResolvedValue(
            this.mocks.testAmazonSqsServerConnection,
            dto,
            SharedStubs.nodeConnectionTestSuccessResult()
        );
    }

    withTestAzureServiceBusServerConnection(dto?: Raven.Server.Web.System.NodeConnectionTestResult) {
        return this.mockResolvedValue(
            this.mocks.testAzureServiceBusServerConnection,
            dto,
            SharedStubs.nodeConnectionTestSuccessResult()
        );
    }

    withTestElasticSearchNodeConnection(dto?: Raven.Server.Web.System.NodeConnectionTestResult) {
        return this.mockResolvedValue(
            this.mocks.testElasticSearchNodeConnection,
            dto,
            SharedStubs.nodeConnectionTestSuccessResult()
        );
    }

    withBackupLocation(dto?: Raven.Server.Web.Studio.DataDirectoryResult) {
        return this.mockResolvedValue(this.mocks.getBackupLocation, dto, TasksStubs.backupLocation());
    }

    withPeriodicBackupServerLimits(dto?: MockedValue<periodicBackupServerLimitsResponse>) {
        return this.mockResolvedValue(
            this.mocks.getPeriodicBackupServerLimits,
            dto,
            TasksStubs.periodicBackupServerLimits()
        );
    }

    withPeriodicBackupConfiguration(
        dto?: MockedValue<Raven.Client.Documents.Operations.Backups.PeriodicBackupConfiguration>
    ) {
        return this.mockResolvedValue(
            this.mocks.getPeriodicBackupConfiguration,
            dto,
            TasksStubs.periodicBackupConfiguration()
        );
    }

    withThrowingPeriodicBackupConfiguration() {
        this.mocks.getPeriodicBackupConfiguration.mockRejectedValue(mockJQueryError("Task not found"));
    }

    withSavePeriodicBackupConfiguration() {
        return this.mockResolvedValue(this.mocks.savePeriodicBackupConfiguration, null, {
            TaskId: 1,
            RaftCommandIndex: 1,
        });
    }

    withStartManualBackup() {
        return this.mockResolvedValue(this.mocks.startManualBackup, null, { OperationId: 1, ResponsibleNode: "A" });
    }

    withCronExpressionOccurrence(
        dto?: MockedValue<Raven.Server.Web.Studio.StudioTasksHandler.NextCronExpressionOccurrence>
    ) {
        return this.mockResolvedValue(
            this.mocks.getCronExpressionOccurrence,
            dto,
            TasksStubs.cronExpressionOccurrence()
        );
    }

    withLocalFolderPathOptions(dto?: Raven.Server.Web.Studio.FolderPathOptions) {
        return this.mockResolvedValue(this.mocks.getLocalFolderPathOptions, dto, TasksStubs.localFolderPathOptions());
    }

    withTestAiConnectionString(dto?: Raven.Server.Documents.AI.AiConnectionTestResult) {
        return this.mockResolvedValue(
            this.mocks.testAiConnectionString,
            dto,
            SharedStubs.aiConnectionTestSuccessResult()
        );
    }

    withJsonSchemaFromSampleObject(dto?: MockedValue<{ Result: string }>) {
        return this.mockResolvedValue(this.mocks.getJsonSchemaFromSampleObject, dto, {
            Result: TasksStubs.getJsonSchemaFromSampleObject(),
        });
    }

    withTestGenAi() {
        return this.mocks.testGenAi.mockImplementation(async (_, dto) => {
            if (dto.TestStage === "CreateContextObjects") {
                return TasksStubs.testGenAiResults_context();
            }

            if (dto.TestStage === "SendToModel") {
                return TasksStubs.testGenAiResults_model();
            }

            if (dto.TestStage === "ApplyUpdateScript") {
                return TasksStubs.testGenAiResults_update();
            }
        });
    }

    withAiModels(dto?: MockedValue<string[]>) {
        return this.mockResolvedValue(this.mocks.getAiModels, dto, SharedStubs.aiModels());
    }

    withTaskErrors(dto?: MockedValue<TaskErrors[]>) {
        return this.mockResolvedValue(this.mocks.getTaskErrors, dto, TasksStubs.taskErrors());
    }

    withEtlStats(dto?: MockedValue<EtlTaskStats[]>) {
        return this.mockResolvedValue(this.mocks.getEtlStats, dto, TasksStubs.etlStats());
    }
}
