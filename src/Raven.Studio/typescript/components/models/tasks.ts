import { loadStatus } from "./common";
import OngoingTaskState = Raven.Client.Documents.Operations.OngoingTasks.OngoingTaskState;
import BackupType = Raven.Client.Documents.Operations.Backups.BackupType;
import PullReplicationMode = Raven.Client.Documents.Operations.Replication.PullReplicationMode;

export interface OngoingTaskHubDefinitionSharedInfo extends OngoingTaskSharedInfo {
    delayReplicationTime: number;
    taskMode: PullReplicationMode;
    hasFiltering: boolean;
}

interface Progress {
    total: number;
    processed: number;
    estimated?: boolean;
}

export interface OngoingTaskNodeEtlProgressDetails {
    global: Progress;
    documents: Progress;
    documentTombstones: Progress;
    counterGroups: Progress;
    transformationName: string;
    disabled: boolean;
    completed: boolean;
    processedPerSecond: number;
    transactionalId?: string;
    estimated: boolean;
}

export interface OngoingTaskNodeReplicationProgressDetails {
    completed: boolean;
    global: Progress;
    documents: Progress;
    documentTombstones: Progress;
    counterGroups: Progress;
    attachments: Progress;
    revisions: Progress;
    timeSeriesDeletedRanges: Progress;
    timeSeries: Progress;
    estimated: boolean;
}

export interface OngoingTaskNodeInternalReplicationProgressDetails extends OngoingTaskNodeReplicationProgressDetails {
    destinationNodeTag: string;
    fromToString: string;
    lastAcceptedChangeVectorFromDestination: string;
    lastSentEtag: number;
    lastDatabaseEtag: number;
    sourceDatabaseChangeVector: string;
}

export interface OngoingTaskNodeInfoDetails {
    taskConnectionStatus: Raven.Client.Documents.Operations.OngoingTasks.OngoingTaskConnectionStatus;
    responsibleNode: string;
    error: string;
}

export interface OngoingTaskNodeInfo<TNodeInfo extends OngoingTaskNodeInfoDetails = OngoingTaskNodeInfoDetails> {
    location: databaseLocationSpecifier;
    status: loadStatus;
    details: TNodeInfo;
}

export interface OngoingEtlTaskNodeInfo<TNodeInfo extends OngoingTaskNodeInfoDetails = OngoingTaskNodeInfoDetails>
    extends OngoingTaskNodeInfo<TNodeInfo> {
    etlProgress: OngoingTaskNodeEtlProgressDetails[];
}

export interface OngoingReplicationProgressAwareTaskNodeInfo<
    TNodeInfo extends OngoingTaskNodeInfoHandlerAwareDetails = OngoingTaskNodeInfoHandlerAwareDetails,
    TProgress extends OngoingTaskNodeReplicationProgressDetails = OngoingTaskNodeReplicationProgressDetails,
> extends OngoingTaskNodeInfo<TNodeInfo> {
    progress: TProgress[];
}

export type OngoingInternalReplicationNodeInfo = OngoingReplicationProgressAwareTaskNodeInfo<
    never,
    OngoingTaskNodeInternalReplicationProgressDetails
> & { error?: string };

export type OngoingSubscriptionTaskNodeInfo = OngoingTaskNodeInfo<OngoingTaskSubscriptionNodeInfoDetails>;

export interface OngoingTaskSharedInfo {
    taskName: string;
    taskId: number;
    taskType: StudioTaskType;
    mentorNodeTag: string; // available only for non-sharded databases
    responsibleNodeTag: string; // available only for non-sharded databases
    taskState: OngoingTaskState;
    serverWide: boolean;
}

export interface OngoingTaskElasticSearchEtlSharedInfo extends OngoingTaskSharedInfo {
    connectionStringName: string;
    nodesUrls: string[];
}

export interface OngoingTaskExternalReplicationSharedInfo extends OngoingTaskSharedInfo {
    destinationDatabase: string;
    destinationUrl: string;
    connectionStringName: string;
    topologyDiscoveryUrls: string[];
    delayReplicationTime: number;
}

export interface OngoingTaskOlapEtlSharedInfo extends OngoingTaskSharedInfo {
    connectionStringName: string;
    destinationDescription: string;
    destinations: string[];
}

export interface OngoingTaskPeriodicBackupSharedInfo extends OngoingTaskSharedInfo {
    backupDestinations: string[];
    lastExecutingNodeTag: string;
    lastFullBackup: string;
    lastIncrementalBackup: string;
    backupType: BackupType;
    encrypted: boolean;
    nextBackup: Raven.Client.Documents.Operations.OngoingTasks.NextBackup;
    retentionPolicy: Raven.Client.Documents.Operations.Backups.RetentionPolicy;
}

export interface OngoingTaskRavenEtlSharedInfo extends OngoingTaskSharedInfo {
    destinationDatabase: string;
    destinationUrl: string;
    connectionStringName: string;
    topologyDiscoveryUrls: string[];
}

export interface OngoingTaskReplicationHubSharedInfo extends OngoingTaskSharedInfo {
    destinationDatabase: string;
    destinationUrl: string;
}

export interface OngoingTaskReplicationSinkSharedInfo extends OngoingTaskSharedInfo {
    destinationDatabase: string;
    destinationUrl: string;
    connectionStringName: string;
    topologyDiscoveryUrls: string[];
    hubName: string;
    mode: PullReplicationMode;
    hubCursor: string;
    sinkCursor: string;
}

export interface OngoingTaskQueueSinkSharedInfo extends OngoingTaskSharedInfo {
    connectionStringName: string;
    url: string;
    queues: string[];
    scriptsCount: number;
    enabledScriptsCount: number;
}

export interface OngoingTaskCdcSinkSharedInfo extends OngoingTaskSharedInfo {
    connectionStringName: string;
    factoryName: string;
    configuration: Raven.Client.Documents.Operations.CdcSink.CdcSinkConfiguration;
    lastBatchTime?: string;
    lastCheckpoint: string;
    secondsSinceLastBatch?: number;
    lastActivityTime?: string;
    secondsSinceLastActivity?: number;
    healthIssue: string;
    error: string;
}

export interface OngoingTaskEmbeddingsGenerationSharedInfo extends OngoingTaskSharedInfo {
    connectionStringName: string;
    identifier: string;
}

export interface OngoingTaskGenAiSharedInfo extends OngoingTaskSharedInfo {
    connectionStringName: string;
    identifier: string;
    nextBatchStartingPoint: string;
}

export type OngoingTaskKafkaEtlSharedInfo = OngoingTaskQueueEtlSharedInfo;

export type OngoingTaskRabbitMqEtlSharedInfo = OngoingTaskQueueEtlSharedInfo;
export type OngoingTaskAzureQueueStorageEtlSharedInfo = OngoingTaskQueueEtlSharedInfo;
export type OngoingTaskAmazonSqsEtlSharedInfo = OngoingTaskQueueEtlSharedInfo;

export type OngoingTaskKafkaSinkSharedInfo = OngoingTaskQueueSinkSharedInfo;

export type OngoingTaskRabbitMqSinkSharedInfo = OngoingTaskQueueSinkSharedInfo;

export type OngoingTaskAzureServiceBusSinkSharedInfo = OngoingTaskQueueSinkSharedInfo;

export interface OngoingTaskQueueEtlSharedInfo extends OngoingTaskSharedInfo {
    connectionStringName: string;
    url: string;
}

export interface OngoingTaskSqlEtlSharedInfo extends OngoingTaskSharedInfo {
    destinationServer: string;
    destinationDatabase: string;
    connectionStringName: string;
    connectionStringDefined: boolean;
}

export interface OngoingTaskSnowflakeEtlSharedInfo extends OngoingTaskSharedInfo {
    connectionStringName: string;
}

export interface OngoingTaskSubscriptionSharedInfo extends OngoingTaskSharedInfo {
    changeVectorForNextBatchStartingPoint: string;
    changeVectorForNextBatchStartingPointPerShard: { [key: string]: string };
    lastBatchAckTime?: string;
    lastClientConnectionTime?: string;
}

export type OngoingTaskElasticSearchEtlNodeInfoDetails = OngoingTaskNodeInfoDetails;

export interface OngoingTaskNodeInfoHandlerAwareDetails extends OngoingTaskNodeInfoDetails {
    handlerId: string;
}

export interface OngoingTaskAbstractReplicationNodeInfoDetails extends OngoingTaskNodeInfoHandlerAwareDetails {
    fromToString: string;
    lastAcceptedChangeVectorFromDestination: string;
    lastSentEtag: number;
    lastDatabaseEtag: number;
    sourceDatabaseChangeVector: string;
}

export type OngoingTaskExternalReplicationNodeInfoDetails = OngoingTaskAbstractReplicationNodeInfoDetails;
export type OngoingTaskInternalReplicationNodeInfoDetails = OngoingTaskAbstractReplicationNodeInfoDetails;

export type OngoingTaskOlapEtlNodeInfoDetails = OngoingTaskNodeInfoDetails;

export interface OngoingTaskPeriodicBackupNodeInfoDetails extends OngoingTaskNodeInfoDetails {
    onGoingBackup: Raven.Client.Documents.Operations.OngoingTasks.RunningBackup;
}

export type OngoingTaskRavenEtlNodeInfoDetails = OngoingTaskNodeInfoDetails;

export type OngoingTaskReplicationHubNodeInfoDetails = OngoingTaskAbstractReplicationNodeInfoDetails;

export type OngoingTaskReplicationSinkNodeInfoDetails = OngoingTaskAbstractReplicationNodeInfoDetails;

export type OngoingTaskSqlEtlNodeInfoDetails = OngoingTaskNodeInfoDetails;

export type OngoingTaskSnowflakeEtlNodeInfoDetails = OngoingTaskNodeInfoDetails;

export type OngoingTaskSubscriptionNodeInfoDetails = OngoingTaskNodeInfoDetails;

export type OngoingTaskKafkaEtlNodeInfoDetails = OngoingTaskNodeInfoDetails;

export type OngoingTaskRabbitMqEtlNodeInfoDetails = OngoingTaskNodeInfoDetails;

export type OngoingTaskAzureQueueStorageEtlNodeInfoDetails = OngoingTaskNodeInfoDetails;

export type OngoingTaskAmazonSqsEtlNodeInfoDetails = OngoingTaskNodeInfoDetails;

export type OngoingTaskAiEtlNodeInfoDetails = OngoingTaskNodeInfoDetails;

export type OngoingTaskKafkaSinkNodeInfoDetails = OngoingTaskNodeInfoDetails;

export type OngoingTaskRabbitMqSinkNodeInfoDetails = OngoingTaskNodeInfoDetails;

export type OngoingTaskAzureServiceBusSinkNodeInfoDetails = OngoingTaskNodeInfoDetails;

export type OngoingTaskCdcSinkNodeInfoDetails = OngoingTaskNodeInfoDetails;

export type AnyEtlOngoingTaskInfo =
    | OngoingTaskSqlEtlInfo
    | OngoingTaskSnowflakeEtlInfo
    | OngoingTaskOlapEtlInfo
    | OngoingTaskElasticSearchEtlInfo
    | OngoingTaskRavenEtlInfo
    | OngoingTaskKafkaEtlInfo
    | OngoingTaskRabbitMqEtlInfo
    | OngoingTaskAzureQueueStorageEtlInfo
    | OngoingTaskAmazonSqsEtlInfo
    | OngoingTaskGenAiInfo
    | OngoingTaskEmbeddingsGenerationInfo;

export interface OngoingTaskInfo<
    TSharded extends OngoingTaskSharedInfo = OngoingTaskSharedInfo,
    TNodesInfo extends OngoingTaskNodeInfo = OngoingTaskNodeInfo,
> {
    shared: TSharded;
    nodesInfo: TNodesInfo[];
    responsibleLocations: databaseLocationSpecifier[];
}

export type OngoingTaskElasticSearchEtlInfo = OngoingTaskInfo<
    OngoingTaskElasticSearchEtlSharedInfo,
    OngoingEtlTaskNodeInfo<OngoingTaskElasticSearchEtlNodeInfoDetails>
>;

export type OngoingTaskExternalReplicationInfo = OngoingTaskInfo<
    OngoingTaskExternalReplicationSharedInfo,
    OngoingReplicationProgressAwareTaskNodeInfo<OngoingTaskExternalReplicationNodeInfoDetails>
>;

export type OngoingTaskOlapEtlInfo = OngoingTaskInfo<
    OngoingTaskOlapEtlSharedInfo,
    OngoingEtlTaskNodeInfo<OngoingTaskOlapEtlNodeInfoDetails>
>;

export type OngoingTaskPeriodicBackupInfo = OngoingTaskInfo<
    OngoingTaskPeriodicBackupSharedInfo,
    OngoingTaskNodeInfo<OngoingTaskPeriodicBackupNodeInfoDetails>
>;

export type OngoingTaskRavenEtlInfo = OngoingTaskInfo<
    OngoingTaskRavenEtlSharedInfo,
    OngoingEtlTaskNodeInfo<OngoingTaskRavenEtlNodeInfoDetails>
>;

export type OngoingTaskReplicationHubInfo = OngoingTaskInfo<
    OngoingTaskReplicationHubSharedInfo,
    OngoingReplicationProgressAwareTaskNodeInfo<OngoingTaskReplicationHubNodeInfoDetails>
>;

export type OngoingTaskHubDefinitionInfo = OngoingTaskInfo<OngoingTaskHubDefinitionSharedInfo, never>;

export type OngoingTaskReplicationSinkInfo = OngoingTaskInfo<
    OngoingTaskReplicationSinkSharedInfo,
    OngoingReplicationProgressAwareTaskNodeInfo<OngoingTaskReplicationSinkNodeInfoDetails>
>;

export type OngoingTaskSqlEtlInfo = OngoingTaskInfo<
    OngoingTaskSqlEtlSharedInfo,
    OngoingEtlTaskNodeInfo<OngoingTaskSqlEtlNodeInfoDetails>
>;

export type OngoingTaskSnowflakeEtlInfo = OngoingTaskInfo<
    OngoingTaskSnowflakeEtlSharedInfo,
    OngoingEtlTaskNodeInfo<OngoingTaskSnowflakeEtlNodeInfoDetails>
>;

export type OngoingTaskKafkaEtlInfo = OngoingTaskInfo<
    OngoingTaskKafkaEtlSharedInfo,
    OngoingEtlTaskNodeInfo<OngoingTaskKafkaEtlNodeInfoDetails>
>;

export type OngoingTaskRabbitMqEtlInfo = OngoingTaskInfo<
    OngoingTaskRabbitMqEtlSharedInfo,
    OngoingEtlTaskNodeInfo<OngoingTaskRabbitMqEtlNodeInfoDetails>
>;

export type OngoingTaskAzureQueueStorageEtlInfo = OngoingTaskInfo<
    OngoingTaskAzureQueueStorageEtlSharedInfo,
    OngoingEtlTaskNodeInfo<OngoingTaskAzureQueueStorageEtlNodeInfoDetails>
>;

export type OngoingTaskAmazonSqsEtlInfo = OngoingTaskInfo<
    OngoingTaskAmazonSqsEtlSharedInfo,
    OngoingEtlTaskNodeInfo<OngoingTaskAmazonSqsEtlNodeInfoDetails>
>;

export type OngoingTaskEmbeddingsGenerationInfo = OngoingTaskInfo<
    OngoingTaskEmbeddingsGenerationSharedInfo,
    OngoingEtlTaskNodeInfo<OngoingTaskAiEtlNodeInfoDetails>
>;

export type OngoingTaskGenAiInfo = OngoingTaskInfo<
    OngoingTaskGenAiSharedInfo,
    OngoingEtlTaskNodeInfo<OngoingTaskAiEtlNodeInfoDetails>
>;

export type OngoingTaskKafkaSinkInfo = OngoingTaskInfo<
    OngoingTaskKafkaSinkSharedInfo,
    OngoingTaskNodeInfo<OngoingTaskKafkaSinkNodeInfoDetails>
>;

export type OngoingTaskRabbitMqSinkInfo = OngoingTaskInfo<
    OngoingTaskRabbitMqSinkSharedInfo,
    OngoingTaskNodeInfo<OngoingTaskRabbitMqSinkNodeInfoDetails>
>;

export type OngoingTaskAzureServiceBusSinkInfo = OngoingTaskInfo<
    OngoingTaskAzureServiceBusSinkSharedInfo,
    OngoingTaskNodeInfo<OngoingTaskAzureServiceBusSinkNodeInfoDetails>
>;

export type OngoingTaskCdcSinkInfo = OngoingTaskInfo<
    OngoingTaskCdcSinkSharedInfo,
    OngoingTaskNodeInfo<OngoingTaskCdcSinkNodeInfoDetails>
>;

export type OngoingTaskSubscriptionInfo = OngoingTaskInfo<
    OngoingTaskSubscriptionSharedInfo,
    OngoingTaskNodeInfo<OngoingTaskSubscriptionNodeInfoDetails>
>;
