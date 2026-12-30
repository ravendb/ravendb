import moment = require("moment");
import collectionsStats = require("models/database/documents/collectionsStats");
import collection = require("models/database/documents/collection");
import OngoingTasksResult = Raven.Server.Web.System.OngoingTasksResult;
import EtlTaskProgress = Raven.Server.Documents.ETL.Stats.EtlTaskProgress;
import EtlType = Raven.Client.Documents.Operations.ETL.EtlType;
import OngoingTaskBackup = Raven.Client.Documents.Operations.OngoingTasks.OngoingTaskBackup;
import OngoingTaskPullReplicationAsSink = Raven.Client.Documents.Operations.OngoingTasks.OngoingTaskPullReplicationAsSink;
import OngoingTaskPullReplicationAsHub = Raven.Client.Documents.Operations.OngoingTasks.OngoingTaskPullReplicationAsHub;
import PullReplicationDefinition = Raven.Client.Documents.Operations.Replication.PullReplicationDefinition;
import OngoingTaskReplication = Raven.Client.Documents.Operations.OngoingTasks.OngoingTaskReplication;
import OngoingTaskSubscription = Raven.Client.Documents.Operations.OngoingTasks.OngoingTaskSubscription;
import GetPeriodicBackupStatusOperationResult = Raven.Client.Documents.Operations.Backups.GetPeriodicBackupStatusOperationResult;
import CloudUploadStatus = Raven.Client.Documents.Operations.Backups.CloudUploadStatus;
import OngoingTaskRavenEtl = Raven.Client.Documents.Operations.OngoingTasks.OngoingTaskRavenEtl;
import OngoingTaskSqlEtl = Raven.Client.Documents.Operations.OngoingTasks.OngoingTaskSqlEtl;
import OngoingTaskOlapEtl = Raven.Client.Documents.Operations.OngoingTasks.OngoingTaskOlapEtl;
import OngoingTaskQueueEtl = Raven.Client.Documents.Operations.OngoingTasks.OngoingTaskQueueEtl;
import OngoingTaskElasticSearchEtl = Raven.Client.Documents.Operations.OngoingTasks.OngoingTaskElasticSearchEtl;
import OngoingTaskQueueSink = Raven.Client.Documents.Operations.OngoingTasks.OngoingTaskQueueSink;
import QueueSinkConfiguration = Raven.Client.Documents.Operations.QueueSink.QueueSinkConfiguration;
import PeriodicBackupStatus = Raven.Client.Documents.Operations.Backups.PeriodicBackupStatus;
import QueueBrokerType = Raven.Client.Documents.Operations.ETL.Queue.QueueBrokerType;
import OngoingTaskCdcSink = Raven.Client.Documents.Operations.OngoingTasks.OngoingTaskCdcSink;
import ReplicationTaskProgress = Raven.Server.Documents.Replication.Stats.ReplicationTaskProgress;
import InternalReplicationTaskProgress = Raven.Server.Documents.Replication.Stats.InternalReplicationTaskProgress;
import ReplicationProcessProgress = Raven.Server.Documents.Replication.Stats.ReplicationProcessProgress;
import OngoingTaskSnowflakeEtl = Raven.Client.Documents.Operations.OngoingTasks.OngoingTaskSnowflakeEtl;
import EmbeddingsGeneration = Raven.Client.Documents.Operations.OngoingTasks.EmbeddingsGeneration;
import GenAi = Raven.Client.Documents.Operations.OngoingTasks.GenAi;
import EtlTaskStats = Raven.Server.Documents.ETL.Stats.EtlTaskStats;
import TaskErrors = Raven.Server.Documents.TasksErrors.TaskErrors;
import CdcTestResult = Raven.Client.Documents.Operations.CdcSink.Test.CdcTestResult;
import BuildInfoWithResourceNames = Raven.Server.Smuggler.Migration.BuildInfoWithResourceNames;

export class TasksStubs {
    static remoteServerBuildInfo(): BuildInfoWithResourceNames {
        return {
            MajorVersion: "V7",
            BuildVersion: 71013,
            ProductVersion: "7.1",
            FullVersion: "7.1.3",
            DatabaseNames: ["Northwind", "Orders"],
            FileSystemNames: [],
            Authorized: true,
            IsLegacyOAuthToken: false,
        };
    }

    static getTasksList(): OngoingTasksResult {
        const emptyPullReplicationDefinition = TasksStubs.getReplicationHubDefinition();
        emptyPullReplicationDefinition.TaskId++;
        emptyPullReplicationDefinition.Name = "EmptyHub";

        return {
            OngoingTasks: [
                TasksStubs.getGenAi(),
                TasksStubs.getEmbeddingsGeneration(),
                TasksStubs.getRavenEtl(),
                TasksStubs.getSql(),
                TasksStubs.getSnowflake(),
                TasksStubs.getOlap(),
                TasksStubs.getElasticSearch(),
                TasksStubs.getPeriodicBackupListItem(),
                TasksStubs.getKafkaEtl(),
                TasksStubs.getRabbitEtl(),
                TasksStubs.getAzureQueueStorageEtl(),
                TasksStubs.getAmazonSqsEtl(),
                TasksStubs.getKafkaSink(),
                TasksStubs.getRabbitSink(),
                TasksStubs.getAzureServiceBusSink(),
                TasksStubs.getCdcSink(),
                TasksStubs.getReplicationSink(),
                TasksStubs.getReplicationHub(),
                TasksStubs.getExternalReplicationListItem(),
                TasksStubs.getSubscription(),
            ],
            PullReplications: [TasksStubs.getReplicationHubDefinition(), emptyPullReplicationDefinition],
            SubscriptionsCount: 0,
        };
    }

    static getEtlTasksProgress(): resultsDto<EtlTaskProgress> {
        return {
            Results: [
                TasksStubs.getRavenEtlProgress(),
                TasksStubs.getSqlProgress(),
                TasksStubs.getSnowflakeProgress(),
                TasksStubs.getOlapProgress(),
                TasksStubs.getElasticsearchProgress(),
                TasksStubs.getKafkaProgress(),
                TasksStubs.getRabbitProgress(),
                TasksStubs.getAzureQueueStorageProgress(),
                TasksStubs.getAmazonSqsProgress(),
                TasksStubs.getGenAiProgress(),
                TasksStubs.getEmbeddingsGenerationProgress(),
            ],
        };
    }

    static getInternalReplicationTasksProgress(): resultsDto<InternalReplicationTaskProgress> {
        return {
            Results: [TasksStubs.getInternalReplicationProgress()],
        };
    }

    static getExternalReplicationTasksProgress(): resultsDto<ReplicationTaskProgress> {
        return {
            Results: [TasksStubs.getExternalReplicationProgress()],
        };
    }

    static subscriptionConnectionDetails(): Raven.Server.Documents.TcpHandlers.SubscriptionConnectionsDetails {
        return {
            Results: [
                {
                    WorkerId: "worker-1",
                    ClientUri: "http://127.0.0.1:5344",
                    Strategy: "OpenIfFree",
                },
            ],
            SubscriptionMode: "None",
        };
    }

    static getManualBackup(): GetPeriodicBackupStatusOperationResult {
        const emptyUpload: CloudUploadStatus = {
            LastFullBackup: null as string,
            LastIncrementalBackup: null as string,
            FullBackupDurationInMs: null as number,
            IncrementalBackupDurationInMs: null as number,
            Exception: null as string,
            Skipped: true,
            UploadProgress: {
                UploadType: "Regular",
                UploadState: "PendingUpload",
                UploadedInBytes: 0,
                TotalInBytes: 0,
                BytesPutsPerSec: 0.0,
                UploadTimeInMs: 0,
            },
        };

        return {
            Status: {
                TaskId: 0,
                BackupType: "Backup",
                IsFull: true,
                NodeTag: "A",
                LastFullBackup: "2022-08-04T12:25:12.9402638Z",
                LastIncrementalBackup: null,
                LastFullBackupInternal: "2022-08-04T12:25:12.9402638Z",
                LastIncrementalBackupInternal: null,
                LocalBackup: {
                    LastFullBackup: "2022-08-04T12:25:52.3441072Z",
                    LastIncrementalBackup: null,
                    FullBackupDurationInMs: 2429,
                    IncrementalBackupDurationInMs: null,
                    Exception: null,
                    BackupDirectory: "c:\\temp\\backup22\\2022-08-04-14-25-12.ravendb-db1-A-backup",
                    FileName: null,
                    TempFolderUsed: false,
                },
                UploadToS3: emptyUpload,
                UploadToGlacier: emptyUpload,
                UploadToAzure: emptyUpload,
                UploadToGoogleCloud: emptyUpload,
                UploadToFtp: emptyUpload,
                LastEtag: 8806,
                LastRaftIndex: { LastEtag: 8 },
                FolderName: "2022-08-04-14-25-12.ravendb-db1-A-backup",
                DurationInMs: 2442,
                LocalRetentionDurationInMs: 0,
                Version: 0,
                Error: null,
                LastOperationId: 3,
                LastDatabaseChangeVector:
                    "A:8806-9igKNP9Qh0WWnuROUXOVjQ, A:2568-F9I6Egqwm0Kz+K0oFVIR9Q, A:13366-IG4VwBTOnkqoT/uwgm2OQg, A:2568-OSKWIRBEDEGoAxbEIiFJeQ",
                IsEncrypted: false,
            },
        };
    }

    static getInternalReplicationProgress(): InternalReplicationTaskProgress {
        const taskName = TasksStubs.getExternalReplicationListItem().TaskName;
        return {
            TaskName: taskName,
            ReplicationType: "External",
            DestinationNodeTag: "C",
            ProcessesProgress: [TasksStubs.getReplicationProcessProgress()],
        };
    }

    static getExternalReplicationProgress(): ReplicationTaskProgress {
        const taskName = TasksStubs.getExternalReplicationListItem().TaskName;
        return {
            TaskName: taskName,
            ReplicationType: "External",
            ProcessesProgress: [TasksStubs.getReplicationProcessProgress()],
        };
    }

    private static getReplicationProcessProgress(): ReplicationProcessProgress {
        return {
            AverageProcessedPerSecond: 20,
            NumberOfDocumentsToProcess: 524,
            TotalNumberOfDocuments: 1024,
            NumberOfCounterGroupsToProcess: 108,
            TotalNumberOfCounterGroups: 200,
            NumberOfDocumentTombstonesToProcess: 123,
            TotalNumberOfDocumentTombstones: 223,
            NumberOfTimeSeriesDeletedRangesToProcess: 0,
            TotalNumberOfTimeSeriesDeletedRanges: 0,
            TotalNumberOfTimeSeriesSegments: 0,
            NumberOfTimeSeriesSegmentsToProcess: 0,
            TotalNumberOfAttachmentTombstones: 10,
            TotalNumberOfRevisionTombstones: 15,
            NumberOfAttachmentsToProcess: 5,
            TotalNumberOfAttachments: 10,
            NumberOfRevisionsToProcess: 2,
            TotalNumberOfRevisions: 7,
            LastSentEtag: 107,
            LastDatabaseEtag: 107,
            DestinationChangeVector: "B:6705-6HDhRgrh10Cyt4vBvkc5IQ, A:2568-F9I6Egqwm0Kz+K0oFVIR9Q",
            SourceChangeVector: "B:6705-6HDhRgrh10Cyt4vBvkc5IQ, A:2568-F9I6Egqwm0Kz+K0oFVIR9Q",
            FromToString: "from sink1 at C to [A/http://127.0.0.1:59690]",
            HandlerId: "hub-id",
            Completed: false,
            Estimated: false,
        };
    }

    static getRavenEtlProgress(): EtlTaskProgress {
        const taskName = TasksStubs.getRavenEtl().TaskName;
        return TasksStubs.getEtlProgress(taskName, "Raven");
    }

    static getSqlProgress(): EtlTaskProgress {
        const taskName = TasksStubs.getSql().TaskName;
        return TasksStubs.getEtlProgress(taskName, "Sql");
    }

    static getSnowflakeProgress(): EtlTaskProgress {
        const taskName = TasksStubs.getSnowflake().TaskName;
        return TasksStubs.getEtlProgress(taskName, "Snowflake");
    }

    static getOlapProgress(): EtlTaskProgress {
        const taskName = TasksStubs.getOlap().TaskName;
        return TasksStubs.getEtlProgress(taskName, "Olap");
    }

    static getKafkaProgress(): EtlTaskProgress {
        const taskName = TasksStubs.getKafkaEtl().TaskName;
        return TasksStubs.getEtlProgress(taskName, "Queue", "bVhBBojWnEOKrsszfuQ+Yg-tst-kafka_Script #1");
    }

    static getRabbitProgress(): EtlTaskProgress {
        const taskName = TasksStubs.getRabbitEtl().TaskName;
        return TasksStubs.getEtlProgress(taskName, "Queue");
    }

    static getAzureQueueStorageProgress(): EtlTaskProgress {
        const taskName = TasksStubs.getAzureQueueStorageEtl().TaskName;
        return TasksStubs.getEtlProgress(taskName, "Queue");
    }

    static getAmazonSqsProgress(): EtlTaskProgress {
        const taskName = TasksStubs.getAmazonSqsEtl().TaskName;
        return TasksStubs.getEtlProgress(taskName, "Queue");
    }

    static getElasticsearchProgress(): EtlTaskProgress {
        const taskName = TasksStubs.getElasticSearch().TaskName;
        return TasksStubs.getEtlProgress(taskName, "ElasticSearch");
    }

    static getGenAiProgress(): EtlTaskProgress {
        const task = TasksStubs.getGenAi();
        return {
            TaskName: task.TaskName,
            EtlType: "GenAi",
            ProcessesProgress: [
                {
                    AverageProcessedPerSecond: 4.2,
                    Disabled: false,
                    Completed: false,
                    NumberOfDocumentsToProcess: 76,
                    TotalNumberOfDocuments: 250,
                    // GenAI doesn't track tombstones, counters or time series
                    NumberOfCounterGroupsToProcess: 0,
                    TotalNumberOfCounterGroups: 0,
                    NumberOfDocumentTombstonesToProcess: 0,
                    TotalNumberOfDocumentTombstones: 0,
                    NumberOfTimeSeriesDeletedRangesToProcess: 0,
                    TotalNumberOfTimeSeriesDeletedRanges: 0,
                    TotalNumberOfTimeSeriesSegments: 0,
                    NumberOfTimeSeriesSegmentsToProcess: 0,
                    TransformationName: task.Configuration.Transforms[0].Name,
                    TransactionalId: "genai-batch-7f3a1c",
                    Estimated: false,
                },
            ],
        };
    }

    static getEmbeddingsGenerationProgress(): EtlTaskProgress {
        const task = TasksStubs.getEmbeddingsGeneration();
        return {
            TaskName: task.TaskName,
            EtlType: "EmbeddingsGeneration",
            ProcessesProgress: [
                {
                    AverageProcessedPerSecond: 11.5,
                    Disabled: false,
                    Completed: false,
                    NumberOfDocumentsToProcess: 312,
                    TotalNumberOfDocuments: 1500,
                    // Embeddings generation doesn't track counters or time series
                    NumberOfCounterGroupsToProcess: 0,
                    TotalNumberOfCounterGroups: 0,
                    NumberOfDocumentTombstonesToProcess: 5,
                    TotalNumberOfDocumentTombstones: 20,
                    NumberOfTimeSeriesDeletedRangesToProcess: 0,
                    TotalNumberOfTimeSeriesDeletedRanges: 0,
                    TotalNumberOfTimeSeriesSegments: 0,
                    NumberOfTimeSeriesSegmentsToProcess: 0,
                    TransformationName: task.Configuration.Transforms[0].Name,
                    TransactionalId: "embeddings-batch-4d21e8",
                    Estimated: false,
                },
            ],
        };
    }

    static getPeriodicBackupListItem(): OngoingTaskBackup {
        return {
            TaskName: "Raven Backup",
            TaskId: 192,
            TaskType: "Backup",
            TaskConnectionStatus: "Active",
            TaskState: "Enabled",
            Error: null,
            MentorNode: null,
            BackupType: "Backup",
            ResponsibleNode: TasksStubs.getResponsibleNode(),
            BackupDestinations: ["Local"],
            IsEncrypted: false,
            LastFullBackup: moment.utc().add(-7, "days").toISOString(),
            NextBackup: {
                IsFull: true,
                DateTime: moment.utc().add(2, "hours").toISOString(),
                TimeSpan: "02:00:00",
            },
            LastIncrementalBackup: moment.utc().add(-3, "days").toISOString(),
            LastExecutingNodeTag: "A",
            OnGoingBackup: null,
            RetentionPolicy: {
                Disabled: true,
                MinimumBackupAgeToKeep: "1.00:00:00",
            },
            PinToMentorNode: false,
            FullBackupFrequency: "0 2 * * 0",
            IncrementalBackupFrequency: "0 2 * * *",
            BackupUploadMode: "Default",
            HasCloudBackup: false,
        };
    }

    static getExternalReplicationListItem(): OngoingTaskReplication {
        return {
            TaskName: "ExternalReplicationTask",
            TaskId: 438,
            TaskType: "Replication",
            MentorNode: null,
            Error: null,
            ResponsibleNode: TasksStubs.getResponsibleNode(),
            TaskState: "Enabled",
            TaskConnectionStatus: "Active",
            ConnectionStringName: "ExtRep-CS",
            DestinationUrl: "http://target-raven:8080",
            DelayReplicationFor: null,
            TopologyDiscoveryUrls: ["http://target-raven:8080"],
            DestinationDatabase: "r-ext",
            PinToMentorNode: false,
            FromToString: "from src at A to [dst @ http://localhost:8080]",
            LastAcceptedChangeVectorFromDestination: "A:1-1DY5O5W9RUCDrntDONmNmw",
            LastSentEtag: 1,
            LastDatabaseEtag: 1,
            SourceDatabaseChangeVector: "A:1-1DY5O5W9RUCDrntDONmNmw",
        };
    }

    static getGenAi(): GenAi {
        return {
            TaskId: 523,
            TaskType: "GenAi",
            ResponsibleNode: TasksStubs.getResponsibleNode(),
            TaskState: "Enabled",
            TaskConnectionStatus: "Active",
            TaskName: "GenAITask",
            MentorNode: null,
            PinToMentorNode: false,
            Error: null,
            ConnectionStringName: "for-gen",
            Configuration: {
                Name: "GenAITask",
                TaskId: 523,
                Disabled: false,
                EtlType: "GenAi",
                ConnectionStringName: "for-gen",
                MentorNode: null,
                PinToMentorNode: false,
                AllowEtlOnNonEncryptedChannel: false,
                Transforms: [
                    {
                        Name: "GenAi-transform-script",
                        Script: "for(const comment of this.Comments)\r\n{\r\n    ai.genContext({\r\n        Text: `Blog post topic: ${this.Topic}. Comment: ${comment.Text}`, \r\n        AuthorName: comment.Author,\r\n        CommentId: comment.Id\r\n    });\r\n}",
                        Collections: ["Posts"],
                        ApplyToAllDocuments: false,
                        DocumentIdPostfix: null,
                        Disabled: false,
                    },
                ],
                Identifier: "genaitask",
                Collection: "Posts",
                Prompt: "Check if the following blog post comment is spam or not. A spam comment typically includes irrelevant or promotional content, excessive links, misleading information, or is written with the intent to manipulate search rankings or advertise products/services. Consider the language, intent, and relevance of the comment to the blog post topic. ",
                SampleObject:
                    '{\r\n    "IsCommentSpam": true,\r\n    "Reason": "Concise reason for why this comment was marked as spam or ham"\r\n}',
                JsonSchema: "",
                UpdateScript:
                    'const idx = this.Comments.findIndex(comment => comment.Id == $input.CommentId);\r\nif ($output.IsCommentSpam) {\r\n    this.Comments.splice(idx, 1);\r\n    const newDocument = { "comment": $input.Text, "@metadata": { "@collection": "spamComments"} };\r\n    put(id(this) +"/spam/", newDocument);\r\n}',
                GenAiTransformation: {
                    Script: "for(const comment of this.Comments)\r\n{\r\n    ai.genContext({\r\n        Text: `Blog post topic: ${this.Topic}. Comment: ${comment.Text}`, \r\n        AuthorName: comment.Author,\r\n        CommentId: comment.Id\r\n    });\r\n}",
                },
                MaxConcurrency: 4,
                // temporary until UI supports queries
                Queries: null,
                EnableTracing: false,
                ExpirationInSec: null,
            },
            ChangeVector: null,
        };
    }

    static getEmbeddingsGeneration(): EmbeddingsGeneration {
        return {
            TaskId: 439,
            TaskType: "EmbeddingsGeneration",
            ResponsibleNode: TasksStubs.getResponsibleNode(),
            TaskState: "Enabled",
            TaskConnectionStatus: "Active",
            TaskName: "EmbeddingsGenerationTask",
            MentorNode: null,
            PinToMentorNode: false,
            Error: null,
            ConnectionStringName: "emb",
            Configuration: {
                Disabled: false,
                EtlType: "EmbeddingsGeneration",
                Name: "EmbeddingsGenerationTask",
                TaskId: 439,
                ConnectionStringName: "emb",
                MentorNode: null,
                PinToMentorNode: false,
                AllowEtlOnNonEncryptedChannel: false,
                Transforms: [
                    {
                        Name: "embeddings-from-paths",
                        Script: null,
                        Collections: ["Products"],
                        ApplyToAllDocuments: false,
                        DocumentIdPostfix: null,
                        Disabled: false,
                    },
                ],
                Identifier: "embeddingsgenerationtask",
                Collection: "Products",
                EmbeddingsPathConfigurations: [
                    {
                        Path: "Name",
                        ChunkingOptions: {
                            OverlapTokens: 0,
                            ChunkingMethod: "PlainTextSplit",
                            MaxTokensPerChunk: 2048,
                            ContextPrefix: null,
                        },
                    },
                ],
                EmbeddingsTransformation: null,
                Quantization: "Single",
                StoreChunkText: false,
                EmbeddingsCacheExpiration: "90.00:00:00",
                ChunkingOptionsForQuerying: {
                    OverlapTokens: 0,
                    ChunkingMethod: "PlainTextSplit",
                    MaxTokensPerChunk: 2048,
                    ContextPrefix: null,
                },
                EmbeddingsCacheForQueryingExpiration: "14.00:00:00",
            },
        };
    }

    static getRavenEtl(): OngoingTaskRavenEtl {
        return {
            TaskName: "RavenETLTask",
            TaskId: 105,
            TaskType: "RavenEtl",
            ConnectionStringName: "RavenETL-CS",
            DestinationUrl: "http://target-etl:8080",
            ResponsibleNode: TasksStubs.getResponsibleNode(),
            TaskState: "Enabled",
            Error: null,
            DestinationDatabase: "target-etl-db",
            MentorNode: null,
            TaskConnectionStatus: "Active",
            TopologyDiscoveryUrls: ["http://url1", "http://url2"],
            PinToMentorNode: false,
            Configuration: null,
        };
    }

    static getSql(): OngoingTaskSqlEtl {
        return {
            TaskName: "SqlTask",
            TaskId: 115,
            TaskType: "SqlEtl",
            ConnectionStringName: "SQL-CS",
            DestinationDatabase: "sql-db1",
            DestinationServer: "mssql:1521",
            ResponsibleNode: TasksStubs.getResponsibleNode(),
            TaskState: "Enabled",
            Error: null,
            MentorNode: null,
            TaskConnectionStatus: "Active",
            ConnectionStringDefined: true,
            PinToMentorNode: false,
            Configuration: null,
        };
    }

    static getSnowflake(): OngoingTaskSnowflakeEtl {
        return {
            TaskName: "SnowflakeTask",
            TaskId: 116,
            TaskType: "SnowflakeEtl",
            ConnectionStringName: "Snowflake-CS",
            ResponsibleNode: TasksStubs.getResponsibleNode(),
            TaskState: "Enabled",
            Error: null,
            MentorNode: null,
            TaskConnectionStatus: "Active",
            ConnectionString: "SNOWFLAKE-CS",
            PinToMentorNode: false,
            Configuration: null,
        };
    }

    static getOlap(): OngoingTaskOlapEtl {
        return {
            TaskName: "OlapTask",
            TaskId: 145,
            TaskType: "OlapEtl",
            ConnectionStringName: "OLAP-CS",
            Destination: "TargetOLAP",
            ResponsibleNode: TasksStubs.getResponsibleNode(),
            TaskState: "Enabled",
            Error: null,
            MentorNode: null,
            TaskConnectionStatus: "Active",
            PinToMentorNode: false,
            Configuration: null,
        };
    }

    static getKafkaEtl(): OngoingTaskQueueEtl {
        return {
            TaskName: "KafkaTask",
            TaskId: 302,
            TaskType: "QueueEtl",
            ConnectionStringName: "Kafka-CS",
            ResponsibleNode: TasksStubs.getResponsibleNode(),
            TaskState: "Enabled",
            Error: null,
            TaskConnectionStatus: "Active",
            MentorNode: null,
            BrokerType: "Kafka",
            Url: "localhost:9092",
            PinToMentorNode: false,
            Configuration: null,
        };
    }

    static getRabbitEtl(): OngoingTaskQueueEtl {
        return {
            TaskName: "RabbitTask",
            TaskId: 303,
            TaskType: "QueueEtl",
            ConnectionStringName: "Rabbit-CS",
            ResponsibleNode: TasksStubs.getResponsibleNode(),
            TaskState: "Enabled",
            Error: null,
            TaskConnectionStatus: "Active",
            MentorNode: null,
            Url: "localhost:6006",
            BrokerType: "RabbitMq",
            PinToMentorNode: false,
            Configuration: null,
        };
    }

    static getAzureQueueStorageEtl(): OngoingTaskQueueEtl {
        return {
            TaskName: "AzureQueueStorageTask",
            TaskId: 304,
            TaskType: "QueueEtl",
            ConnectionStringName: "AQS-CS",
            ResponsibleNode: TasksStubs.getResponsibleNode(),
            TaskState: "Enabled",
            Error: null,
            TaskConnectionStatus: "Active",
            MentorNode: null,
            Url: "localhost:6056",
            BrokerType: "AzureQueueStorage",
            PinToMentorNode: false,
            Configuration: null,
        };
    }

    static getAmazonSqsEtl(): OngoingTaskQueueEtl {
        return {
            TaskName: "AmazonSqsTask",
            TaskId: 305,
            TaskType: "QueueEtl",
            ConnectionStringName: "AQS-CS",
            ResponsibleNode: TasksStubs.getResponsibleNode(),
            TaskState: "Enabled",
            Error: null,
            TaskConnectionStatus: "Active",
            MentorNode: null,
            Url: "https://queue.amazonaws.com",
            BrokerType: "AmazonSqs",
            PinToMentorNode: false,
            Configuration: null,
        };
    }

    static getPeriodicBackupStatus(): PeriodicBackupStatus {
        return { ...TasksStubs.getManualBackup().Status, Error: null };
    }

    static getFailedPeriodicBackupStatus(): PeriodicBackupStatus {
        return {
            ...TasksStubs.getPeriodicBackupStatus(),
            Error: {
                At: "2022-08-05T02:00:03.1234567Z",
                Exception:
                    "System.Net.WebException: Unable to connect to the remote server (ftp://backups.example.com)",
            },
        };
    }

    private static getQueueSinkConfiguration(
        name: string,
        taskId: number,
        brokerType: QueueBrokerType,
        connectionStringName: string,
        queues: string[]
    ): QueueSinkConfiguration {
        return {
            Name: name,
            TaskId: taskId,
            BrokerType: brokerType,
            ConnectionStringName: connectionStringName,
            Disabled: false,
            MentorNode: null,
            PinToMentorNode: false,
            Scripts: [
                { Name: "Script #1", Queues: queues, Script: "this.Put(this.Id, this)", Disabled: false },
                { Name: "Script #2", Queues: ["archive"], Script: "", Disabled: true },
            ],
        };
    }

    static getKafkaSink(): OngoingTaskQueueSink {
        return {
            TaskName: "KafkaSinkTask",
            TaskId: 705,
            TaskType: "QueueSink",
            ConnectionStringName: "Kafka-CS",
            ResponsibleNode: TasksStubs.getResponsibleNode(),
            TaskState: "Enabled",
            Error: null,
            TaskConnectionStatus: "Active",
            MentorNode: null,
            BrokerType: "Kafka",
            Url: "localhost:9092",
            PinToMentorNode: false,
            Configuration: TasksStubs.getQueueSinkConfiguration("KafkaSinkTask", 705, "Kafka", "Kafka-CS", [
                "orders",
                "payments",
            ]),
        };
    }

    static getRabbitSink(): OngoingTaskQueueSink {
        return {
            TaskName: "RabbitSinkTask",
            TaskId: 706,
            TaskType: "QueueSink",
            ConnectionStringName: "Rabbit-CS",
            ResponsibleNode: TasksStubs.getResponsibleNode(),
            TaskState: "Enabled",
            Error: null,
            TaskConnectionStatus: "Active",
            MentorNode: null,
            Url: "localhost:6006",
            BrokerType: "RabbitMq",
            PinToMentorNode: false,
            Configuration: TasksStubs.getQueueSinkConfiguration("RabbitSinkTask", 706, "RabbitMq", "Rabbit-CS", [
                "orders",
            ]),
        };
    }

    static getAzureServiceBusSink(): OngoingTaskQueueSink {
        return {
            TaskName: "AzureServiceBusSinkTask",
            TaskId: 707,
            TaskType: "QueueSink",
            ConnectionStringName: "azure-service-bus-name",
            ResponsibleNode: TasksStubs.getResponsibleNode(),
            TaskState: "Enabled",
            Error: null,
            TaskConnectionStatus: "Active",
            MentorNode: null,
            BrokerType: "AzureServiceBus",
            Url: "mynamespace.servicebus.windows.net",
            PinToMentorNode: false,
            Configuration: TasksStubs.getQueueSinkConfiguration(
                "AzureServiceBusSinkTask",
                707,
                "AzureServiceBus",
                "azure-service-bus-name",
                ["orders", "invoices"]
            ),
        };
    }

    static getCdcSink(): OngoingTaskCdcSink {
        return {
            TaskName: "CdcSinkTask",
            TaskId: 583,
            TaskType: "CdcSink",
            TaskConnectionStatus: "Active",
            TaskState: "Enabled",
            Error: null,
            ResponsibleNode: TasksStubs.getResponsibleNode(),
            MentorNode: null,
            PinToMentorNode: false,
            ConnectionStringName: "sql-name",
            FactoryName: "System.Data.SqlClient",
            HealthIssue: null,
            LastCheckpoint: null,
            Configuration: {
                TaskId: 583,
                Name: "CdcSinkTask",
                Disabled: false,
                ConnectionStringName: "sql-name",
                MentorNode: null,
                PinToMentorNode: false,
                Postgres: null,
                SkipInitialLoad: false,
                Tables: [
                    {
                        SourceTableName: "orders",
                        SourceTableSchema: "dbo",
                        CollectionName: "Orders",
                        Disabled: false,
                        PrimaryKeyColumns: ["Id"],
                        Columns: [
                            {
                                Column: "Id",
                                Name: "Id",
                                Type: "Default",
                            },
                            {
                                Column: "Company",
                                Name: "Company",
                                Type: "Default",
                            },
                        ],
                        EmbeddedTables: [
                            {
                                SourceTableName: "order_lines",
                                SourceTableSchema: "dbo",
                                PropertyName: "Lines",
                                Type: "Array",
                                PrimaryKeyColumns: ["Id"],
                                JoinColumns: ["OrderId"],
                                CaseSensitiveKeys: false,
                                Columns: [
                                    {
                                        Column: "Product",
                                        Name: "Product",
                                        Type: "Default",
                                    },
                                ],
                                EmbeddedTables: [],
                                LinkedTables: [],
                                OnDelete: {
                                    IgnoreDeletes: false,
                                    Patch: null,
                                },
                                Patch: null,
                            },
                        ],
                        LinkedTables: [
                            {
                                SourceTableName: "companies",
                                SourceTableSchema: "dbo",
                                PropertyName: "Company",
                                LinkedCollectionName: "Companies",
                                JoinColumns: ["CompanyId"],
                            },
                        ],
                        OnDelete: {
                            IgnoreDeletes: false,
                            Patch: null,
                        },
                        Patch: null,
                    },
                ],
            },
        };
    }

    static testCdcSink(): Raven.Client.Documents.Operations.CdcSink.Test.TestCdcSinkMappingResult {
        return {
            Errors: [],
            Warnings: [],
            Results: [
                {
                    DebugOutput: [],
                    Document: JSON.stringify({
                        Id: "orders/1",
                        Company: "companies/1",
                        Lines: [
                            {
                                Product: "products/1",
                            },
                        ],
                    }),
                    DocumentId: "Orders/1",
                    Error: null,
                    IgnoreDeletes: false,
                    SourceRow: JSON.stringify({
                        Id: "1",
                        CompanyId: "companies/1",
                    }),
                    WouldDelete: false,
                },
            ],
        };
    }

    static verifyCdcSink(): CdcTestResult {
        return {
            Success: true,
            Error: null,
            CompletedTables: ["dbo.orders", "dbo.order_lines"],
            Warnings: [],
        };
    }

    static verifyCdcSinkWarning(): CdcTestResult {
        return {
            Success: true,
            Error: null,
            CompletedTables: ["dbo.orders", "dbo.order_lines"],
            Warnings: ["Source cleanup failed: publication rvn_cdc_p_8f3a was left in place."],
        };
    }

    static verifyCdcSinkFailed(): CdcTestResult {
        return {
            Success: false,
            Error:
                "System.InvalidOperationException: The database user must have the REPLICATION role attribute to create a replication slot.\n" +
                "   at Raven.Server.Documents.CdcSink.PostgresCdcSinkProcess.EnsureReplicationSlotAsync()",
            CompletedTables: [],
            Warnings: ["Source cleanup failed: publication rvn_cdc_p_8f3a was left in place."],
        };
    }

    static cdcSinkTaskSchema(): Raven.Client.Documents.Operations.CdcSink.Schema.CdcSinkSourceSchema {
        return {
            CatalogName: "Northwind",
            Errors: [],
            HasPermissionToSetup: true,
            Success: true,
            Warnings: [],
            Tables: [
                {
                    SourceTableSchema: "dbo",
                    SourceTableName: "orders",
                    IsCdcEnabled: true,
                    UnsupportedReason: null,
                    Warnings: [],
                    PrimaryKeyColumns: ["Id"],
                    Columns: [
                        {
                            Name: "Id",
                            NativeType: "nvarchar",
                            SuggestedType: "Default",
                            IsPrimaryKey: true,
                            IsCdcCapturable: true,
                            UnsupportedReason: null,
                        },
                        {
                            Name: "CompanyId",
                            NativeType: "nvarchar",
                            SuggestedType: "Default",
                            IsPrimaryKey: false,
                            IsCdcCapturable: true,
                            UnsupportedReason: null,
                        },
                    ],
                    ForeignKeys: [
                        {
                            Columns: ["CompanyId"],
                            ReferencedSchema: "dbo",
                            ReferencedTable: "companies",
                            ReferencedColumns: ["Id"],
                        },
                    ],
                },
                {
                    SourceTableSchema: "dbo",
                    SourceTableName: "companies",
                    IsCdcEnabled: true,
                    UnsupportedReason: null,
                    Warnings: [],
                    PrimaryKeyColumns: ["Id"],
                    Columns: [
                        {
                            Name: "Id",
                            NativeType: "nvarchar",
                            SuggestedType: "Default",
                            IsPrimaryKey: true,
                            IsCdcCapturable: true,
                            UnsupportedReason: null,
                        },
                        {
                            Name: "Name",
                            NativeType: "nvarchar",
                            SuggestedType: "Default",
                            IsPrimaryKey: false,
                            IsCdcCapturable: true,
                            UnsupportedReason: null,
                        },
                    ],
                    ForeignKeys: [],
                },
            ],
        };
    }

    static getReplicationSink(): OngoingTaskPullReplicationAsSink {
        return {
            TaskName: "ReplicationSinkTask",
            TaskId: 243,
            TaskType: "PullReplicationAsSink",
            MentorNode: null,
            ResponsibleNode: TasksStubs.getResponsibleNode(),
            TaskState: "Enabled",
            Error: null,
            TaskConnectionStatus: "Active",
            ConnectionStringName: "Hub-cs",
            Mode: "SinkToHub",
            HubName: "HubName",
            DestinationDatabase: "hub-db",
            DestinationUrl: "http://hub-server:8080",
            AllowedHubToSinkPaths: null,
            AllowedSinkToHubPaths: null,
            TopologyDiscoveryUrls: ["http://hub-server:8080"],
            AccessName: null,
            CertificatePublicKey: null,
            PinToMentorNode: false,
            HubCursor: "A:123-aaaaaaaaaaaaaaaaaaaaaa",
            SinkCursor: "B:456-bbbbbbbbbbbbbbbbbbbbbb",
        };
    }

    static getReplicationHub(): OngoingTaskPullReplicationAsHub {
        return {
            TaskName: "sink1",
            TaskId: 287,
            TaskConnectionStatus: "Active",
            TaskState: "Enabled",
            Error: null,
            ResponsibleNode: TasksStubs.getResponsibleNode(),
            TaskType: "PullReplicationAsHub",
            MentorNode: null,
            HandlerId: "hub-id",
            DestinationDatabase: "target-hub-db",
            DestinationUrl: "http://target-hub-host:8080",
            DelayReplicationFor: null,
            PinToMentorNode: false,
            FromToString: "from src at A to [dst @ http://localhost:8080]",
            LastAcceptedChangeVectorFromDestination: "A:1-1DY5O5W9RUCDrntDONmNmw",
            LastSentEtag: 1,
            LastDatabaseEtag: 1,
            SourceDatabaseChangeVector: "A:1-1DY5O5W9RUCDrntDONmNmw",
        };
    }

    static getReplicationHubDefinition(): PullReplicationDefinition {
        return {
            TaskId: 287,
            MentorNode: null,
            Disabled: false,
            Mode: "SinkToHub",
            DelayReplicationFor: null,
            PreventDeletionsMode: "None",
            Name: "hub1",
            WithFiltering: false,
            PinToMentorNode: false,
        };
    }

    static getElasticSearch(): OngoingTaskElasticSearchEtl {
        return {
            TaskName: "ElasticSearchTask",
            TaskId: 185,
            TaskType: "ElasticSearchEtl",
            ConnectionStringName: "ES-CS",
            ResponsibleNode: TasksStubs.getResponsibleNode(),
            TaskState: "Enabled",
            Error: null,
            MentorNode: null,
            TaskConnectionStatus: "Active",
            NodesUrls: ["http://elastic1:8081", "http://elastic2:8081"],
            PinToMentorNode: false,
            Configuration: null,
        };
    }

    static getSubscription(): OngoingTaskSubscription {
        return {
            TaskName: "NewOrdersSubTask",
            TaskId: 524,
            TaskState: "Enabled",
            Error: null,
            ResponsibleNode: TasksStubs.getResponsibleNode(),
            TaskConnectionStatus: "Active",
            MentorNode: null,
            TaskType: "Subscription",
            Disabled: false,
            ArchivedDataProcessingBehavior: null,
            SubscriptionId: 524,
            ChangeVectorForNextBatchStartingPoint: "B:884-7YtyJhmi/k+as1eW7RRJWQ, A:856-TtyicrkQAUKtvYiwGx0yoA",
            LastBatchAckTime: moment.utc().add(-1, "hours").toISOString(),
            Query: "from Orders",
            SubscriptionName: "NamedSubscription",
            LastClientConnectionTime: moment.utc().add(-2, "hours").toISOString(),
            ChangeVectorForNextBatchStartingPointPerShard: null,
            PinToMentorNode: false,
        };
    }

    private static getResponsibleNode(): Raven.Client.ServerWide.Operations.NodeId {
        return {
            NodeTag: "C",
            NodeUrl: "http://raven-c",
            ResponsibleNode: "C",
        };
    }

    private static getEtlProgress(taskName: string, etlType: EtlType, transactionalId?: string): EtlTaskProgress {
        return {
            TaskName: taskName,
            ProcessesProgress: [
                {
                    AverageProcessedPerSecond: 36.7,
                    Disabled: false,
                    Completed: false,
                    NumberOfDocumentsToProcess: 524,
                    TotalNumberOfDocuments: 1024,
                    NumberOfCounterGroupsToProcess: 108,
                    TotalNumberOfCounterGroups: 200,
                    NumberOfDocumentTombstonesToProcess: 123,
                    TotalNumberOfDocumentTombstones: 223,
                    NumberOfTimeSeriesDeletedRangesToProcess: 0,
                    TotalNumberOfTimeSeriesDeletedRanges: 0,
                    TotalNumberOfTimeSeriesSegments: 0,
                    NumberOfTimeSeriesSegmentsToProcess: 0,
                    TransformationName: "Script #1",
                    TransactionalId: transactionalId,
                    Estimated: true,
                },
            ],
            EtlType: etlType,
        };
    }

    static getSampleDataClasses(): string {
        return `using System;
using System.Collections.Generic;
using Raven.Client.Documents.Session.TimeSeries;

namespace Orders
{
    public sealed class Company
    {
        public string Id { get; set; }
        public string ExternalId { get; set; }
        public string Name { get; set; }
        public Contact Contact { get; set; }
        public Address Address { get; set; }
        public string Phone { get; set; }
        public string Fax { get; set; }

        public sealed class StockPrice
        {
            [TimeSeriesValue(0)] public double Open { get; set; }
            [TimeSeriesValue(1)] public double Close { get; set; }
            [TimeSeriesValue(2)] public double High { get; set; }
            [TimeSeriesValue(3)] public double Low { get; set; }
            [TimeSeriesValue(4)] public double Volume { get; set; }
        }
    }
    // ...
`;
    }

    static emptyCollectionsStats(): Partial<collectionsStats> {
        return {
            collections: [],
        };
    }

    static notEmptyCollectionsStats(): Partial<collectionsStats> {
        return {
            collections: [new collection("some-collection-name", 2)],
        };
    }

    static backupLocation(): Raven.Server.Web.Studio.DataDirectoryResult {
        return {
            List: [
                {
                    NodeTag: "A",
                    FullPath: "/",
                    FreeSpaceInBytes: 6126075904,
                    FreeSpaceHumane: "5.705 GBytes",
                    TotalSpaceInBytes: 20738408448,
                    TotalSpaceHumane: "19.314 GBytes",
                    Error: "Cannot write to directory path: /",
                },
            ],
        };
    }

    static periodicBackupServerLimits(): periodicBackupServerLimitsResponse {
        return {
            LocalRootPath: null,
            AllowedAwsRegions: null,
            AllowedDestinations: null,
            EnableUnencryptedBackupForEncryptedDatabase: true,
        };
    }

    static periodicBackupConfiguration(): Raven.Client.Documents.Operations.Backups.PeriodicBackupConfiguration {
        return {
            TaskId: 1,
            Name: "Nightly backup",
            Disabled: false,
            BackupType: "Backup",
            BackupUploadMode: "Default",
            FullBackupFrequency: "0 2 * * 0",
            IncrementalBackupFrequency: "30 * * * *",
            MentorNode: null,
            PinToMentorNode: false,
            CreatedAt: null,
            MaxReadOpsPerSecond: 1000,
            SnapshotSettings: null,
            BackupEncryptionSettings: { EncryptionMode: "None", Key: null },
            RetentionPolicy: { Disabled: false, MinimumBackupAgeToKeep: "3.00:00:00" },
            LocalSettings: {
                Disabled: false,
                FolderPath: "/var/lib/ravendb/backups",
                GetBackupConfigurationScript: null,
            },
            S3Settings: {
                Disabled: false,
                GetBackupConfigurationScript: null,
                AwsAccessKey: "access-key",
                AwsSecretKey: "secret-key",
                AwsSessionToken: null,
                AwsRegionName: "us-east-1",
                RemoteFolderName: "nightly",
                BucketName: "ravendb-backups",
                CustomServerUrl: null,
                ForcePathStyle: false,
                DisableChecksumValidation: false,
                StorageClass: "Standard",
            },
            AzureSettings: {
                Disabled: false,
                GetBackupConfigurationScript: {
                    Exec: "/opt/scripts/get-azure-credentials.sh",
                    Arguments: "--environment production",
                    TimeoutInMs: 10000,
                },
                AccountName: null,
                AccountKey: null,
                SasToken: null,
                StorageContainer: null,
                RemoteFolderName: null,
            },
            GlacierSettings: null,
            GoogleCloudSettings: null,
            FtpSettings: null,
        };
    }

    static cronExpressionOccurrence(): Raven.Server.Web.Studio.StudioTasksHandler.NextCronExpressionOccurrence {
        const nextRun = new Date(Date.now() + 15 * 60 * 60 * 1000).toISOString();
        return {
            IsValid: true,
            ErrorMessage: null,
            Utc: nextRun,
            ServerTime: nextRun,
        };
    }

    static localFolderPathOptions(): Raven.Server.Web.Studio.FolderPathOptions {
        return {
            List: ["/bin", "/boot", "/data", "/dev", "/etc"],
        };
    }

    static getJsonSchemaFromSampleObject(): string {
        return JSON.stringify(
            {
                type: "object",
                properties: {
                    orderId: { type: "string", description: "The ID of the order the customer complains about" },
                    problem: { type: "string", description: "Describe the problem" },
                },
                required: ["orderId", "problem"],
                additionalProperties: false,
            },
            null,
            4
        );
    }

    static testGenAiResults_context(): Raven.Server.Documents.ETL.Providers.AI.GenAi.Test.GenAiTestScriptResult {
        return {
            DebugActions: null,
            ModifiedDocument: null,
            OriginalDocument: null,
            Status: null,
            TransformationErrors: [],
            DebugOutput: [],
            InputDocument: {
                Name: "My first post",
                Comments: [
                    {
                        Id: "comment/1",
                        Text: "This is spam",
                        Author: "Bob",
                    },
                    {
                        Id: "comment/2",
                        Text: "This is not spam",
                        Author: "Joe",
                    },
                ],
            },
            OutputDocument: null,
            Results: [
                {
                    ContextOutput: {
                        Context: {
                            Text: "This is spam",
                            Author: "Bob",
                            Id: "comment/1",
                        },
                        IsCached: true,
                        AiHash: "MWoEsxOgGzl1OZarcxjlIki5ELBagYJjX/uIPHEFcxA=",
                        Attachments: [
                            {
                                Name: "heart.png",
                                Type: "image/png",
                                RemoteStorageId: undefined,
                                Source: "FromAttachment",
                                Data: "[Hash:'FLNK25A3VOpVPIiusBEZMwUU5mWqSZR7T2OqYF4nBfA=']",
                                DownloadDurationInMs: 0,
                            },
                            {
                                Name: "transactions.csv",
                                Type: "text/plain",
                                RemoteStorageId: undefined,
                                Source: "FromAttachment",
                                Data: "Date,Description,Category,Amount\r\n2025-01-01,Grocery Store,food,45.32\r\n2025-01-02,Utility Bill,Ut...",
                                DownloadDurationInMs: 0,
                            },
                        ],
                    },
                    ModelOutput: null,
                    DocumentId: null,
                },
                {
                    ContextOutput: {
                        Context: {
                            Text: "This is not spam",
                            Author: "Joe",
                            Id: "comment/2",
                        },
                        IsCached: true,
                        AiHash: "tDRYDLQP/Q7sNmY6ZCRCcMUwwGdD1Lp05/Evybr7C0s=",
                        Attachments: [
                            {
                                Name: "heart.png",
                                Type: "image/png",
                                RemoteStorageId: undefined,
                                Source: "FromAttachment",
                                Data: "[Hash:'FLNK25A3VOpVPIiusBEZMwUU5mWqSZR7T2OqYF4nBfA=']",
                                DownloadDurationInMs: 0,
                            },
                            {
                                Name: "transactions.csv",
                                Type: "text/plain",
                                RemoteStorageId: undefined,
                                Source: "FromAttachment",
                                Data: "Date,Description,Category,Amount\r\n2025-01-01,Grocery Store,food,45.32\r\n2025-01-02,Utility Bill,Ut...",
                                DownloadDurationInMs: 0,
                            },
                        ],
                    },
                    ModelOutput: null,
                    DocumentId: null,
                },
            ],
        };
    }

    static testGenAiResults_model(): Raven.Server.Documents.ETL.Providers.AI.GenAi.Test.GenAiTestScriptResult {
        return {
            DebugActions: null,
            ModifiedDocument: null,
            OriginalDocument: null,
            Status: null,
            TransformationErrors: [],
            DebugOutput: [],
            InputDocument: {
                Name: "My first post",
                Comments: [
                    {
                        Id: "comment/1",
                        Text: "This is spam",
                        Author: "Bob",
                    },
                    {
                        Id: "comment/2",
                        Text: "This is not spam",
                        Author: "Joe",
                    },
                ],
            },
            OutputDocument: null,
            Results: [
                {
                    ContextOutput: {
                        Context: {
                            Text: "This is spam",
                            Author: "Bob",
                            Id: "comment/1",
                        },
                        IsCached: true,
                        AiHash: "MWoEsxOgGzl1OZarcxjlIki5ELBagYJjX/uIPHEFcxA=",
                        Attachments: [],
                    },
                    ModelOutput: {
                        Usage: {
                            PromptTokens: 22,
                            CompletionTokens: 28,
                            CachedTokens: 10,
                            ReasoningTokens: 20,
                            TotalTokens: 80,
                        },
                        Output: {
                            Blocked: true,
                            Reason: "Spam detected",
                        },
                        ConversationDocument: {
                            Agent: null,
                            Parameters: {
                                Name: "Chai",
                                CategoryId: "categories/1-A",
                            },
                            Messages: [
                                {
                                    role: "system",
                                    content: "Get product category based on name",
                                    date: "2025-11-14T11:52:05.0963677Z",
                                },
                                {
                                    role: "user",
                                    content: "AI Agent Parameters:\nName = Chai\r\nCategoryId = categories/1-A\r\n",
                                    date: "2025-11-14T11:52:05.0963919Z",
                                },
                                {
                                    role: "user",
                                    content: '{"Name":"Chai","CategoryId":"categories/1-A"}',
                                    date: "2025-11-14T11:52:05.0964144Z",
                                },
                                {
                                    role: "assistant",
                                    content: null,
                                    tool_calls: [
                                        {
                                            id: "call_XtK92jZdo34uCuKbaX2VIqF0",
                                            type: "function",
                                            function: {
                                                name: "GetCategoryDocument",
                                                arguments: '{"ProductCategoryId":"categories/1-A"}',
                                            },
                                        },
                                    ],
                                    refusal: null,
                                    annotations: [],
                                    date: "2025-11-14T11:52:06.1390164Z",
                                    usage: {
                                        PromptTokens: 162,
                                        CompletionTokens: 20,
                                        TotalTokens: 182,
                                        CachedTokens: 0,
                                        ReasoningTokens: 0,
                                    },
                                },
                                {
                                    tool_call_id: "call_XtK92jZdo34uCuKbaX2VIqF0",
                                    role: "tool",
                                    content:
                                        '[{"Name":"Beverages","Description":"Soft drinks, coffees, teas, beers, and ales","@metadata":{"@id":"categories/1-A","@last-modified":"2018-07-27T12:15:47.7253469Z"}}]',
                                    date: "2025-11-14T11:52:06.1405566Z",
                                },
                                {
                                    role: "assistant",
                                    content: '{"Category":"Beverages"}',
                                    refusal: null,
                                    annotations: [],
                                    date: "2025-11-14T11:52:08.1190319Z",
                                    usage: {
                                        PromptTokens: 66,
                                        CompletionTokens: 50,
                                        TotalTokens: 116,
                                        CachedTokens: 0,
                                        ReasoningTokens: 0,
                                    },
                                },
                            ],
                            LinkedConversations: [],
                            TotalUsage: {
                                PromptTokens: 410,
                                CompletionTokens: 70,
                                TotalTokens: 480,
                                CachedTokens: 0,
                                ReasoningTokens: 0,
                            },
                            OpenActionCalls: {},
                            LastMessageAt: "2025-11-14T11:52:08.1190319Z",
                            CreatedAt: "2025-11-14T11:52:05.0963258Z",
                            Expires: null,
                            CurrentUsage: {
                                PromptTokens: 248,
                                CompletionTokens: 50,
                                TotalTokens: 298,
                                CachedTokens: 0,
                                ReasoningTokens: 0,
                            },
                            RemainingToolIterations: 16,
                            "@metadata": {
                                "@collection": "@conversations",
                            },
                        },
                    },
                    DocumentId: null,
                },
                {
                    ContextOutput: {
                        Context: {
                            Text: "This is spam",
                            Author: "Bob",
                            Id: "comment/2",
                        },
                        IsCached: true,
                        AiHash: "MWoEsxOgGzl1OZarcxjlIki5ELBagYJjX/uIPHEFcxA=",
                        Attachments: [],
                    },
                    ModelOutput: {
                        Usage: {
                            PromptTokens: 22,
                            CompletionTokens: 28,
                            CachedTokens: 10,
                            ReasoningTokens: 20,
                            TotalTokens: 80,
                        },
                        Output: {
                            Blocked: true,
                            Reason: "Spam detected",
                        },
                        ConversationDocument: {
                            Agent: null,
                            Parameters: {
                                Name: "Chai",
                                CategoryId: "categories/1-A",
                            },
                            Messages: [
                                {
                                    role: "system",
                                    content: "Get product category based on name",
                                    date: "2025-11-14T11:52:05.0963677Z",
                                },
                                {
                                    role: "user",
                                    content: "AI Agent Parameters:\nName = Chai\r\nCategoryId = categories/1-A\r\n",
                                    date: "2025-11-14T11:52:05.0963919Z",
                                },
                                {
                                    role: "user",
                                    content: '{"Name":"Chai","CategoryId":"categories/1-A"}',
                                    date: "2025-11-14T11:52:05.0964144Z",
                                },
                                {
                                    role: "assistant",
                                    content: null,
                                    tool_calls: [
                                        {
                                            id: "call_XtK92jZdo34uCuKbaX2VIqF0",
                                            type: "function",
                                            function: {
                                                name: "GetCategoryDocument",
                                                arguments: '{"ProductCategoryId":"categories/1-A"}',
                                            },
                                        },
                                    ],
                                    refusal: null,
                                    annotations: [],
                                    date: "2025-11-14T11:52:06.1390164Z",
                                    usage: {
                                        PromptTokens: 162,
                                        CompletionTokens: 20,
                                        TotalTokens: 182,
                                        CachedTokens: 0,
                                        ReasoningTokens: 0,
                                    },
                                },
                                {
                                    tool_call_id: "call_XtK92jZdo34uCuKbaX2VIqF0",
                                    role: "tool",
                                    content:
                                        '[{"Name":"Beverages","Description":"Soft drinks, coffees, teas, beers, and ales","@metadata":{"@id":"categories/1-A","@last-modified":"2018-07-27T12:15:47.7253469Z"}}]',
                                    date: "2025-11-14T11:52:06.1405566Z",
                                },
                                {
                                    role: "assistant",
                                    content: '{"Category":"Beverages"}',
                                    refusal: null,
                                    annotations: [],
                                    date: "2025-11-14T11:52:08.1190319Z",
                                    usage: {
                                        PromptTokens: 66,
                                        CompletionTokens: 50,
                                        TotalTokens: 116,
                                        CachedTokens: 0,
                                        ReasoningTokens: 0,
                                    },
                                },
                            ],
                            LinkedConversations: [],
                            TotalUsage: {
                                PromptTokens: 410,
                                CompletionTokens: 70,
                                TotalTokens: 480,
                                CachedTokens: 0,
                                ReasoningTokens: 0,
                            },
                            OpenActionCalls: {},
                            LastMessageAt: "2025-11-14T11:52:08.1190319Z",
                            CreatedAt: "2025-11-14T11:52:05.0963258Z",
                            Expires: null,
                            CurrentUsage: {
                                PromptTokens: 248,
                                CompletionTokens: 50,
                                TotalTokens: 298,
                                CachedTokens: 0,
                                ReasoningTokens: 0,
                            },
                            RemainingToolIterations: 16,
                            "@metadata": {
                                "@collection": "@conversations",
                            },
                        },
                    },
                    DocumentId: null,
                },
            ],
        };
    }

    static testGenAiResults_update(): Raven.Server.Documents.ETL.Providers.AI.GenAi.Test.GenAiTestScriptResult {
        return {
            DebugActions: null,
            ModifiedDocument: null,
            OriginalDocument: null,
            Status: null,
            TransformationErrors: [],
            DebugOutput: [],
            InputDocument: {
                Name: "My first post",
                Comments: [
                    {
                        Id: "comment/1",
                        Text: "This is spam",
                        Author: "Bob",
                    },
                    {
                        Id: "comment/2",
                        Text: "This is not spam",
                        Author: "Joe",
                    },
                ],
            },
            OutputDocument: {
                Name: "My first post",
                Comments: [
                    {
                        Id: "comment/2",
                        Text: "This is not spam",
                        Author: "Joe",
                    },
                ],
            },
            Results: [
                {
                    ContextOutput: {
                        Context: {
                            Text: "This is spam",
                            Author: "Bob",
                            Id: "comment/1",
                        },
                        IsCached: true,
                        AiHash: "MWoEsxOgGzl1OZarcxjlIki5ELBagYJjX/uIPHEFcxA=",
                        Attachments: [],
                    },
                    ModelOutput: {
                        Usage: {
                            PromptTokens: 22,
                            CompletionTokens: 28,
                            CachedTokens: 10,
                            ReasoningTokens: 20,
                            TotalTokens: 80,
                        },
                        Output: {
                            Blocked: true,
                            Reason: "Spam detected",
                        },
                        ConversationDocument: null,
                    },
                    DocumentId: null,
                },
                {
                    ContextOutput: {
                        Context: {
                            Text: "This is not spam",
                            Author: "Joe",
                            Id: "comment/2",
                        },
                        IsCached: true,
                        AiHash: "tDRYDLQP/Q7sNmY6ZCRCcMUwwGdD1Lp05/Evybr7C0s=",
                        Attachments: [],
                    },
                    ModelOutput: {
                        Usage: {
                            PromptTokens: 23,
                            CompletionTokens: 58,
                            CachedTokens: 10,
                            ReasoningTokens: 20,
                            TotalTokens: 111,
                        },
                        Output: {
                            Blocked: false,
                            Reason: "No spam found",
                        },
                        ConversationDocument: null,
                    },
                    DocumentId: null,
                },
            ],
        };
    }

    static taskErrors(): TaskErrors[] {
        return [
            {
                TaskName: "CdcSinkTask",
                Category: "CdcSink",
                EtlSubType: null,
                ProcessErrors: [
                    {
                        TaskName: "CdcSinkTask",
                        CreatedAt: "2026-04-27T11:20:13.9928839",
                        Step: "Configuration",
                        Error: "dummy error",
                        AffectedDocumentsCount: 0,
                    },
                ],
                ItemErrors: [
                    {
                        TaskName: "CdcSinkTask",
                        DocumentId: "orders/1-A",
                        CreatedAt: "2026-04-27T11:20:13.9928839",
                        Step: "Load",
                        Error: "dummy error",
                    },
                ],
            },
            {
                TaskName: "AzureETL/T1",
                Category: "Etl",
                EtlType: "Queue",
                EtlSubType: "AzureQueueStorage",
                ProcessErrors: [
                    {
                        TaskName: "AzureETL/T1",
                        CreatedAt: "2026-04-27T11:20:13.9928839",
                        Step: "Transformation",
                        Error: "dummy error",
                        AffectedDocumentsCount: 1,
                    },
                ],
                ItemErrors: [],
            },
            {
                TaskName: "ElasticETL/T1",
                Category: "Etl",
                EtlType: "ElasticSearch",
                EtlSubType: null,
                ProcessErrors: [
                    {
                        TaskName: "ElasticETL/T1",
                        CreatedAt: "2026-04-27T11:20:13.9928839",
                        Step: "Transformation",
                        Error: "dummy error",
                        AffectedDocumentsCount: 1,
                    },
                ],
                ItemErrors: [],
            },
            {
                TaskName: "EmbeddingsETL/embeddings-transform-script",
                Category: "Ai",
                EtlType: "EmbeddingsGeneration",
                EtlSubType: null,
                ProcessErrors: [
                    {
                        TaskName: "EmbeddingsETL/embeddings-transform-script",
                        CreatedAt: "2026-04-27T11:20:13.9928839",
                        Step: "Transformation",
                        Error: "dummy error",
                        AffectedDocumentsCount: 1,
                    },
                ],
                ItemErrors: [],
            },
            {
                TaskName: "GenAiETL/GenAi-transform-script",
                Category: "Ai",
                EtlType: "GenAi",
                EtlSubType: null,
                ProcessErrors: [
                    {
                        TaskName: "GenAiETL/GenAi-transform-script",
                        CreatedAt: "2026-04-27T11:20:13.9928839",
                        Step: "Transformation",
                        Error: "dummy error",
                        AffectedDocumentsCount: 1,
                    },
                ],
                ItemErrors: [],
            },
            {
                TaskName: "KafkaETL/T1",
                Category: "Etl",
                EtlType: "Queue",
                EtlSubType: "Kafka",
                ProcessErrors: [
                    {
                        TaskName: "KafkaETL/T1",
                        CreatedAt: "2026-04-27T11:20:13.9928839",
                        Step: "Transformation",
                        Error: "dummy error",
                        AffectedDocumentsCount: 1,
                    },
                ],
                ItemErrors: [],
            },
            {
                TaskName: "OlapETL/T1",
                Category: "Etl",
                EtlType: "Olap",
                EtlSubType: null,
                ProcessErrors: [
                    {
                        TaskName: "OlapETL/T1",
                        CreatedAt: "2026-04-27T11:20:13.9928839",
                        Step: "Transformation",
                        Error: "dummy error",
                        AffectedDocumentsCount: 1,
                    },
                ],
                ItemErrors: [],
            },
            {
                TaskName: "RabbitETL/T1",
                Category: "Etl",
                EtlType: "Queue",
                EtlSubType: "RabbitMq",
                ProcessErrors: [
                    {
                        TaskName: "RabbitETL/T1",
                        CreatedAt: "2026-04-27T11:20:13.9928839",
                        Step: "Transformation",
                        Error: "dummy error",
                        AffectedDocumentsCount: 1,
                    },
                ],
                ItemErrors: [],
            },
            {
                TaskName: "RavenETL/T1",
                Category: "Etl",
                EtlType: "Raven",
                EtlSubType: null,
                ProcessErrors: [
                    {
                        TaskName: "RavenETL/T1",
                        CreatedAt: "2026-04-27T11:20:13.9928839",
                        Step: "Transformation",
                        Error: "dummy error",
                        AffectedDocumentsCount: 1,
                    },
                ],
                ItemErrors: [],
            },
            {
                TaskName: "SnowflakeETL/T1",
                Category: "Etl",
                EtlType: "Snowflake",
                EtlSubType: null,
                ProcessErrors: [
                    {
                        TaskName: "SnowflakeETL/T1",
                        CreatedAt: "2026-04-27T11:20:13.9928839",
                        Step: "Transformation",
                        Error: "dummy error",
                        AffectedDocumentsCount: 1,
                    },
                ],
                ItemErrors: [],
            },
            {
                TaskName: "SqlETL/T1",
                Category: "Etl",
                EtlType: "Sql",
                EtlSubType: null,
                ProcessErrors: [
                    {
                        TaskName: "SqlETL/T1",
                        CreatedAt: "2026-04-27T11:20:13.9928839",
                        Step: "Transformation",
                        Error: "dummy error",
                        AffectedDocumentsCount: 1,
                    },
                ],
                ItemErrors: [],
            },
            {
                TaskName: "SqsETL/T1",
                Category: "Etl",
                EtlType: "Queue",
                EtlSubType: "AmazonSqs",
                ProcessErrors: [
                    {
                        TaskName: "SqsETL/T1",
                        CreatedAt: "2026-04-27T11:20:13.9928839",
                        Step: "Transformation",
                        Error: "dummy error",
                        AffectedDocumentsCount: 1,
                    },
                ],
                ItemErrors: [],
            },
            {
                TaskName: "EmbeddingsETL/embeddings-transform-script",
                Category: "Ai",
                EtlType: "EmbeddingsGeneration",
                EtlSubType: null,
                ProcessErrors: [],
                ItemErrors: [],
            },
            {
                TaskName: "GenAiETL/GenAi-transform-script",
                Category: "Ai",
                EtlType: "GenAi",
                EtlSubType: null,
                ProcessErrors: [],
                ItemErrors: [],
            },
        ];
    }

    static etlStats(): EtlTaskStats[] {
        return [
            {
                TaskName: "AzureETL",
                TaskId: 22,
                EtlType: "Queue",
                EtlSubType: "AzureQueueStorage",
                NodeTag: "A",
                ShardNumber: null,
                Stats: [
                    {
                        TransformationName: "T1",
                        Statistics: {
                            LastLoadErrorTime: null,
                            LastProcessedEtag: 0,
                            TransformationSuccesses: 0,
                            TransformationErrors: 0,
                            LoadSuccesses: 0,
                            LoadErrors: 0,
                            AverageErrorsRatio: 0.0,
                            HealthStatus: "Healthy",
                            NextBatchRetryTime: null,
                            LastSuccessfulBatchTime: null,
                            BatchStopReason: null,
                            LastChangeVector: "",
                            LastSlowSqlWarningsInCurrentBatch: undefined,
                            LoadSuccessesInCurrentBatch: 0,
                            WasLatestLoadSuccessful: false,
                        },
                    },
                ],
            },
            {
                TaskName: "ElasticETL",
                TaskId: 16,
                EtlType: "ElasticSearch",
                EtlSubType: null,
                NodeTag: "A",
                ShardNumber: null,
                Stats: [
                    {
                        TransformationName: "T1",
                        Statistics: {
                            LastLoadErrorTime: null,
                            LastProcessedEtag: 0,
                            TransformationSuccesses: 0,
                            TransformationErrors: 0,
                            LoadSuccesses: 0,
                            LoadErrors: 0,
                            AverageErrorsRatio: 0.0,
                            HealthStatus: "Healthy",
                            NextBatchRetryTime: null,
                            LastSuccessfulBatchTime: null,
                            BatchStopReason: null,
                            LastChangeVector: "",
                            LastSlowSqlWarningsInCurrentBatch: undefined,
                            LoadSuccessesInCurrentBatch: 0,
                            WasLatestLoadSuccessful: false,
                        },
                    },
                ],
            },
            {
                TaskName: "EmbeddingsETL",
                TaskId: 26,
                EtlType: "EmbeddingsGeneration",
                EtlSubType: null,
                NodeTag: "A",
                ShardNumber: null,
                Stats: [
                    {
                        TransformationName: "embeddings-transform-script",
                        Statistics: {
                            LastLoadErrorTime: null,
                            LastProcessedEtag: 0,
                            TransformationSuccesses: 0,
                            TransformationErrors: 0,
                            LoadSuccesses: 0,
                            LoadErrors: 0,
                            AverageErrorsRatio: 0.0,
                            HealthStatus: "Healthy",
                            NextBatchRetryTime: null,
                            LastSuccessfulBatchTime: null,
                            BatchStopReason: null,
                            LastChangeVector: "",
                            LastSlowSqlWarningsInCurrentBatch: undefined,
                            LoadSuccessesInCurrentBatch: 0,
                            WasLatestLoadSuccessful: false,
                        },
                    },
                ],
            },
            {
                TaskName: "GenAiETL",
                TaskId: 28,
                EtlType: "GenAi",
                EtlSubType: null,
                NodeTag: "A",
                ShardNumber: null,
                Stats: [
                    {
                        TransformationName: "GenAi-transform-script",
                        Statistics: {
                            LastLoadErrorTime: null,
                            LastProcessedEtag: 0,
                            TransformationSuccesses: 0,
                            TransformationErrors: 0,
                            LoadSuccesses: 0,
                            LoadErrors: 0,
                            AverageErrorsRatio: 0.0,
                            HealthStatus: "Healthy",
                            NextBatchRetryTime: null,
                            LastSuccessfulBatchTime: null,
                            BatchStopReason: null,
                            LastChangeVector: "",
                            LastSlowSqlWarningsInCurrentBatch: undefined,
                            LoadSuccessesInCurrentBatch: 0,
                            WasLatestLoadSuccessful: false,
                        },
                    },
                ],
            },
            {
                TaskName: "KafkaETL",
                TaskId: 18,
                EtlType: "Queue",
                EtlSubType: "Kafka",
                NodeTag: "A",
                ShardNumber: null,
                Stats: [
                    {
                        TransformationName: "T1",
                        Statistics: {
                            LastLoadErrorTime: null,
                            LastProcessedEtag: 0,
                            TransformationSuccesses: 0,
                            TransformationErrors: 0,
                            LoadSuccesses: 0,
                            LoadErrors: 0,
                            AverageErrorsRatio: 0.0,
                            HealthStatus: "Healthy",
                            NextBatchRetryTime: null,
                            LastSuccessfulBatchTime: null,
                            BatchStopReason: null,
                            LastChangeVector: "",
                            LastSlowSqlWarningsInCurrentBatch: undefined,
                            LoadSuccessesInCurrentBatch: 0,
                            WasLatestLoadSuccessful: false,
                        },
                    },
                ],
            },
            {
                TaskName: "OlapETL",
                TaskId: 14,
                EtlType: "Olap",
                EtlSubType: null,
                NodeTag: "A",
                ShardNumber: null,
                Stats: [
                    {
                        TransformationName: "T1",
                        Statistics: {
                            LastLoadErrorTime: null,
                            LastProcessedEtag: 0,
                            TransformationSuccesses: 0,
                            TransformationErrors: 0,
                            LoadSuccesses: 0,
                            LoadErrors: 0,
                            AverageErrorsRatio: 0.0,
                            HealthStatus: "Healthy",
                            NextBatchRetryTime: null,
                            LastSuccessfulBatchTime: null,
                            BatchStopReason: null,
                            LastChangeVector: "",
                            LastSlowSqlWarningsInCurrentBatch: undefined,
                            LoadSuccessesInCurrentBatch: 0,
                            WasLatestLoadSuccessful: false,
                        },
                    },
                ],
            },
            {
                TaskName: "RabbitETL",
                TaskId: 20,
                EtlType: "Queue",
                EtlSubType: "RabbitMq",
                NodeTag: "A",
                ShardNumber: null,
                Stats: [
                    {
                        TransformationName: "T1",
                        Statistics: {
                            LastLoadErrorTime: null,
                            LastProcessedEtag: 0,
                            TransformationSuccesses: 0,
                            TransformationErrors: 0,
                            LoadSuccesses: 0,
                            LoadErrors: 0,
                            AverageErrorsRatio: 0.0,
                            HealthStatus: "Healthy",
                            NextBatchRetryTime: null,
                            LastSuccessfulBatchTime: null,
                            BatchStopReason: null,
                            LastChangeVector: "",
                            LastSlowSqlWarningsInCurrentBatch: undefined,
                            LoadSuccessesInCurrentBatch: 0,
                            WasLatestLoadSuccessful: false,
                        },
                    },
                ],
            },
            {
                TaskName: "RavenETL",
                TaskId: 8,
                EtlType: "Raven",
                EtlSubType: null,
                NodeTag: "A",
                ShardNumber: null,
                Stats: [
                    {
                        TransformationName: "T1",
                        Statistics: {
                            LastLoadErrorTime: null,
                            LastProcessedEtag: 0,
                            TransformationSuccesses: 0,
                            TransformationErrors: 0,
                            LoadSuccesses: 0,
                            LoadErrors: 0,
                            AverageErrorsRatio: 0.0,
                            HealthStatus: "Healthy",
                            NextBatchRetryTime: null,
                            LastSuccessfulBatchTime: null,
                            BatchStopReason: null,
                            LastChangeVector: "",
                            LastSlowSqlWarningsInCurrentBatch: undefined,
                            LoadSuccessesInCurrentBatch: 0,
                            WasLatestLoadSuccessful: false,
                        },
                    },
                ],
            },
            {
                TaskName: "SnowflakeETL",
                TaskId: 12,
                EtlType: "Snowflake",
                EtlSubType: null,
                NodeTag: "A",
                ShardNumber: null,
                Stats: [
                    {
                        TransformationName: "T1",
                        Statistics: {
                            LastLoadErrorTime: null,
                            LastProcessedEtag: 0,
                            TransformationSuccesses: 0,
                            TransformationErrors: 0,
                            LoadSuccesses: 0,
                            LoadErrors: 0,
                            AverageErrorsRatio: 0.0,
                            HealthStatus: "Healthy",
                            NextBatchRetryTime: null,
                            LastSuccessfulBatchTime: null,
                            BatchStopReason: null,
                            LastChangeVector: "",
                            LastSlowSqlWarningsInCurrentBatch: undefined,
                            LoadSuccessesInCurrentBatch: 0,
                            WasLatestLoadSuccessful: false,
                        },
                    },
                ],
            },
            {
                TaskName: "SqlETL",
                TaskId: 10,
                EtlType: "Sql",
                EtlSubType: null,
                NodeTag: "A",
                ShardNumber: null,
                Stats: [
                    {
                        TransformationName: "T1",
                        Statistics: {
                            LastLoadErrorTime: null,
                            LastProcessedEtag: 0,
                            TransformationSuccesses: 0,
                            TransformationErrors: 0,
                            LoadSuccesses: 0,
                            LoadErrors: 0,
                            AverageErrorsRatio: 0.0,
                            HealthStatus: "Healthy",
                            NextBatchRetryTime: null,
                            LastSuccessfulBatchTime: null,
                            BatchStopReason: null,
                            LastChangeVector: "",
                            LastSlowSqlWarningsInCurrentBatch: undefined,
                            LoadSuccessesInCurrentBatch: 0,
                            WasLatestLoadSuccessful: false,
                        },
                    },
                ],
            },
            {
                TaskName: "SqsETL",
                TaskId: 24,
                EtlType: "Queue",
                EtlSubType: "AmazonSqs",
                NodeTag: "A",
                ShardNumber: null,
                Stats: [
                    {
                        TransformationName: "T1",
                        Statistics: {
                            LastLoadErrorTime: null,
                            LastProcessedEtag: 0,
                            TransformationSuccesses: 0,
                            TransformationErrors: 0,
                            LoadSuccesses: 0,
                            LoadErrors: 0,
                            AverageErrorsRatio: 0.0,
                            HealthStatus: "Healthy",
                            NextBatchRetryTime: null,
                            LastSuccessfulBatchTime: null,
                            BatchStopReason: null,
                            LastChangeVector: "",
                            LastSlowSqlWarningsInCurrentBatch: undefined,
                            LoadSuccessesInCurrentBatch: 0,
                            WasLatestLoadSuccessful: false,
                        },
                    },
                ],
            },
        ];
    }
}
