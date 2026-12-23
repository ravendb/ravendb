import reactUtils = require("common/reactUtils");
import intermediateMenuItem = require("common/shell/menu/intermediateMenuItem");
import leafMenuItem = require("common/shell/menu/leafMenuItem");
import BackupsPage = require("components/pages/database/tasks/backups/BackupsPage");
import CreateSampleData = require("components/pages/database/tasks/createSampleData/CreateSampleData");
import EditCdcSinkTask = require("components/pages/database/tasks/ongoingTasks/editTasks/editCdcSinkTask/EditCdcSinkTask");
import EditBackupTask = require("components/pages/database/tasks/backups/editBackupTask/EditBackupTask");
import EditGenAiTask = require("components/pages/database/tasks/ongoingTasks/editTasks/editGenAiTask/EditGenAiTask");
import ImportDataOptions = require("components/pages/database/tasks/importData/ImportDataOptions");
import ImportDatabaseFromFile = require("components/pages/database/tasks/importData/importFromFile/ImportDatabaseFromFile");
import MigrateRavenDbDatabase = require("components/pages/database/tasks/importData/migrateRavenDb/MigrateRavenDbDatabase");
import ImportCollectionFromCsv = require("components/pages/database/tasks/importData/importFromCsv/ImportCollectionFromCsv");
import OngoingTasksPage = require("components/pages/database/tasks/ongoingTasks/OngoingTasksPage");
import AddNewOngoingTask = require("components/pages/database/tasks/ongoingTasks/AddNewOngoingTask");
import separatorMenuItem = require("common/shell/menu/separatorMenuItem");
import TasksErrorsPage = require("components/pages/database/tasks/tasksErrors/TasksErrorsPage");
import footer = require("common/shell/footer")

export = getTasksMenuItem;

function getTasksMenuItem(appUrls: computedAppUrls) {
    const tasksItems: menuItem[] = [
        new leafMenuItem({
            route: 'databases/tasks/backups',
            moduleId: reactUtils.bridgeToReact(BackupsPage.BackupsPage, "nonShardedView"),
            shardingMode: "allShards",
            title: 'Backups',
            nav: true,
            css: 'icon-backups',
            dynamicHash: appUrls.backupsUrl,
        }),
        new leafMenuItem({
            route: 'databases/tasks/editPeriodicBackupTask',
            moduleId: reactUtils.bridgeToReact(EditBackupTask.default, "nonShardedView"),
            shardingMode: "allShards",
            title: 'Backup Task',
            nav: false,
            css: "icon-plus",
            dynamicHash: appUrls.editPeriodicBackupTask("Backups", true),
            itemRouteToHighlight: 'databases/tasks/backups',
            search: {
                overrideTitle: "Add New Backup Task",
                alternativeTitles: ["Create Manual Backup Task"],
            }
        }),
        new leafMenuItem({
            route: 'databases/tasks/editPeriodicBackupTask',
            moduleId: reactUtils.bridgeToReact(EditBackupTask.default, "nonShardedView"),
            shardingMode: "allShards",
            title: 'Backup Task',
            nav: false,
            css: "icon-plus",
            dynamicHash: appUrls.editPeriodicBackupTask("Backups", false),
            itemRouteToHighlight: 'databases/tasks/backups',
            search: {
                overrideTitle: "Add New Periodic Backup Task",
                alternativeTitles: ["Create Periodic Backup Task"],
            }
        }),
        new leafMenuItem({
            route: 'databases/tasks/ongoingTasks',
            moduleId: reactUtils.bridgeToReact(OngoingTasksPage.OngoingTasksPage, "nonShardedView"),
            shardingMode: "allShards",
            title: 'Ongoing Tasks',
            nav: true,
            css: 'icon-manage-ongoing-tasks',
            dynamicHash: appUrls.ongoingTasksUrl,
            search: {
                alternativeTitles:[
                    "ETL",
                    "Hub",
                    "Sink",
                    "Subscription",
                    "Replication",
                ],
                innerActions: [
                    { name: "Enable Database Task" },
                    { name: "Disable Database Task" },
                    { name: "Edit Database Task" },
                    { name: "Delete Database Task", alternativeNames: ["Remove Database Task"] },
                ],
            },
        }),
        new leafMenuItem({
            route: 'databases/tasks/addNewOngoingTasks',
            moduleId: reactUtils.bridgeToReact(AddNewOngoingTask.default, "nonShardedView"),
            shardingMode: "allShards",
            title: 'Add new ongoing task',
            nav: false,
            css: "icon-plus",
            dynamicHash: appUrls.addNewOngoingTaskUrl(false),
            itemRouteToHighlight: 'databases/tasks/addNewOngoingTasks',
        }),
        new leafMenuItem({
            route: 'databases/tasks/importOptions',
            moduleId: reactUtils.bridgeToReact(ImportDataOptions.default, "nonShardedView"),
            shardingMode: "allShards",
            title: 'Import Data',
            nav: true,
            css: 'icon-import-database',
            dynamicHash: appUrls.importDataOptionsUrl,
            requiredAccess: "DatabaseReadWrite",
        }),
        new leafMenuItem({
            route: 'databases/tasks/import/file',
            moduleId: reactUtils.bridgeToReact(ImportDatabaseFromFile.default, "nonShardedView"),
            shardingMode: "allShards",
            title: 'Import Data',
            nav: false,
            css: 'icon-import-database',
            dynamicHash: appUrls.importDatabaseFromFileUrl,
            itemRouteToHighlight: 'databases/tasks/importOptions',
            requiredAccess: "DatabaseReadWrite",
            search: {
                overrideTitle: "Import Database From File",
            },
        }),
        new leafMenuItem({
            route: 'databases/tasks/import/migrateRavenDB',
            moduleId: reactUtils.bridgeToReact(MigrateRavenDbDatabase.default, "nonShardedView"),
            shardingMode: "allShards",
            title: 'Import Data',
            nav: false,
            css: 'icon-import-database',
            dynamicHash: appUrls.migrateRavenDbDatabaseUrl,
            itemRouteToHighlight: 'databases/tasks/importOptions',
            requiredAccess: "DatabaseReadWrite",
            search: {
                overrideTitle: "Import Database From RavenDB Server",
            },
        }),
        new leafMenuItem({
            route: 'databases/tasks/import/csv',
            moduleId: reactUtils.bridgeToReact(ImportCollectionFromCsv.default, "nonShardedView"),
            shardingMode: "allShards",
            title: 'Import Data',
            nav: false,
            css: 'icon-import-database',
            dynamicHash: appUrls.importCollectionFromCsv,
            itemRouteToHighlight: 'databases/tasks/importOptions',
            requiredAccess: "DatabaseReadWrite",
            search: {
                overrideTitle: "Import documents from a CSV",
            },
        }),
        new leafMenuItem({
            route: 'databases/tasks/import*details',
            moduleId: require('viewmodels/database/tasks/importParent'),
            title: 'Import Data',
            nav: false,
            css: 'icon-import-database',
            dynamicHash: appUrls.importDatabaseFromFileUrl,
            itemRouteToHighlight: 'databases/tasks/importOptions',
            requiredAccess: "DatabaseReadWrite",
            search: {
                isExcluded: true,
            },
        }),
        new leafMenuItem({
            route: 'databases/tasks/import/sql',
            moduleId: require('viewmodels/database/tasks/importDatabaseFromSql'),
            title: 'Import Data',
            nav: false,
            css: 'icon-import-database',
            dynamicHash: appUrls.importDatabaseFromSql,
            itemRouteToHighlight: 'databases/tasks/importOptions',
            search: {
                overrideTitle: "Import documents from a SQL",
            },
        }),
        new leafMenuItem({
            route: 'databases/tasks/migrate',
            moduleId: require('viewmodels/database/tasks/migrateDatabase'),
            title: 'Import Data',
            nav: false,
            css: 'icon-import-database',
            dynamicHash: appUrls.migrateDatabaseUrl,
            itemRouteToHighlight: 'databases/tasks/importOptions',
            search: {
                overrideTitle: "Migrate data from another database",
            },
        }),
        new leafMenuItem({
            route: 'databases/tasks/exportDatabase',
            moduleId: require('viewmodels/database/tasks/exportDatabase'),
            shardingMode: "allShards",
            title: 'Export Database',
            nav: true,
            css: 'icon-export-database',
            dynamicHash: appUrls.exportDatabaseUrl
        }),
        new leafMenuItem({
            route: 'databases/tasks/sampleData',
            moduleId: reactUtils.bridgeToReact(CreateSampleData.default, "nonShardedView"),
            shardingMode: "allShards",
            title: 'Create Sample Data',
            nav: true,
            css: 'icon-create-sample-data',
            dynamicHash: appUrls.sampleDataUrl,
            requiredAccess: "DatabaseReadWrite"
        }),
        new leafMenuItem({
            route: 'databases/tasks/editExternalReplicationTask',
            moduleId: require('viewmodels/database/tasks/editExternalReplicationTask'),
            shardingMode: "allShards",
            title: 'External Replication Task',
            nav: false,
            css: "icon-plus",
            dynamicHash: appUrls.editExternalReplicationTaskUrl,
            itemRouteToHighlight: 'databases/tasks/ongoingTasks',
            search: {
                overrideTitle: "Add New External Replication Task",
                alternativeTitles: ["Create External Replication Task"],
            }
        }),
        new leafMenuItem({
            route: 'databases/tasks/editReplicationHubTask',
            moduleId: require('viewmodels/database/tasks/editReplicationHubTask'),
            shardingMode: "allShards",
            title: 'Replication Hub Task',
            nav: false,
            css: "icon-plus",
            dynamicHash: appUrls.editReplicationHubTaskUrl,
            itemRouteToHighlight: 'databases/tasks/ongoingTasks',
            search: {
                overrideTitle: "Add New Replication Hub Task",
                alternativeTitles: ["Create Replication Hub Task"],
            }
        }),
        new leafMenuItem({
            route: 'databases/tasks/editReplicationSinkTask',
            moduleId: require('viewmodels/database/tasks/editReplicationSinkTask'),
            shardingMode: "allShards",
            title: 'Replication Sink Task',
            nav: false,
            css: "icon-plus",
            dynamicHash: appUrls.editReplicationSinkTaskUrl,
            itemRouteToHighlight: 'databases/tasks/ongoingTasks',
            search: {
                overrideTitle: "Add New Replication Sink Task",
                alternativeTitles: ["Create Replication Sink Task"],
            }
        }),
        new leafMenuItem({
            route: 'databases/tasks/editSubscriptionTask',
            moduleId: require('viewmodels/database/tasks/editSubscriptionTask'),
            shardingMode: "allShards",
            title: 'Subscription Task',
            nav: false,
            css: "icon-plus",
            dynamicHash: appUrls.editSubscriptionTaskUrl,
            itemRouteToHighlight: 'databases/tasks/ongoingTasks',
            search: {
                overrideTitle: "Add New Subscription Task",
                alternativeTitles: ["Create Subscription Task"],
            }
        }),
        new leafMenuItem({
            route: 'databases/tasks/editRavenEtlTask',
            moduleId: require('viewmodels/database/tasks/editRavenEtlTask'),
            shardingMode: "allShards",
            title: 'RavenDB ETL Task',
            nav: false,
            css: "icon-plus",
            dynamicHash: appUrls.editRavenEtlTaskUrl,
            itemRouteToHighlight: 'databases/tasks/ongoingTasks',
            search: {
                overrideTitle: "Add New RavenDB ETL Task",
                alternativeTitles: ["Create RavenDB ETL Task"],
            }
        }),
        new leafMenuItem({
            route: 'databases/tasks/editSqlEtlTask',
            moduleId: require('viewmodels/database/tasks/editSqlEtlTask'),
            shardingMode: "allShards",
            title: 'SQL ETL Task',
            nav: false,
            css: "icon-plus",
            dynamicHash: appUrls.editSqlEtlTaskUrl,
            itemRouteToHighlight: 'databases/tasks/ongoingTasks',
            search: {
                overrideTitle: "Add New SQL ETL Task",
                alternativeTitles: ["Create SQL ETL Task"],
            }
        }),
        new leafMenuItem({
            route: 'databases/tasks/editSnowflakeEtlTask',
            moduleId: require('viewmodels/database/tasks/editSnowflakeEtlTask'),
            shardingMode: "allShards",
            title: 'Snowflake ETL Task',
            nav: false,
            css: "icon-plus",
            dynamicHash: appUrls.editSnowflakeEtlTaskUrl,
            itemRouteToHighlight: 'databases/tasks/ongoingTasks',
            search: {
                overrideTitle: "Add New Snowflake ETL Task",
                alternativeTitles: ["Create Snowflake ETL Task"],
            }
        }),
        new leafMenuItem({
            route: 'databases/tasks/editOlapEtlTask',
            moduleId: require('viewmodels/database/tasks/editOlapEtlTask'),
            shardingMode: "allShards",
            title: 'OLAP ETL Task',
            nav: false,
            css: "icon-plus",
            dynamicHash: appUrls.editOlapEtlTaskUrl,
            itemRouteToHighlight: 'databases/tasks/ongoingTasks',
            search: {
                overrideTitle: "Add New OLAP ETL Task",
                alternativeTitles: ["Create OLAP ETL Task"],
            }
        }),
        new leafMenuItem({
            route: 'databases/tasks/editElasticSearchEtlTask',
            moduleId: require('viewmodels/database/tasks/editElasticSearchEtlTask'),
            shardingMode: "allShards",
            title: 'Elastic Search ETL Task',
            nav: false,
            css: "icon-plus",
            dynamicHash: appUrls.editElasticSearchEtlTaskUrl,
            itemRouteToHighlight: 'databases/tasks/ongoingTasks',
            search: {
                overrideTitle: "Add New Elastic Search ETL Task",
                alternativeTitles: ["Create Elastic Search ETL Task"],
            }
        }),
        new leafMenuItem({
            route: 'databases/tasks/editKafkaEtlTask',
            moduleId: require('viewmodels/database/tasks/editKafkaEtlTask'),
            title: 'Kafka ETL Task',
            nav: false,
            css: "icon-plus",
            dynamicHash: appUrls.editKafkaEtlTaskUrl,
            itemRouteToHighlight: 'databases/tasks/ongoingTasks',
            search: {
                overrideTitle: "Add New Kafka ETL Task",
                alternativeTitles: ["Create Kafka ETL Task"],
            }
        }),
        new leafMenuItem({
            route: 'databases/tasks/editRabbitMqEtlTask',
            moduleId: require('viewmodels/database/tasks/editRabbitMqEtlTask'),
            title: 'RabbitMQ ETL Task',
            nav: false,
            css: "icon-plus",
            dynamicHash: appUrls.editRabbitMqEtlTaskUrl,
            itemRouteToHighlight: 'databases/tasks/ongoingTasks',
            search: {
                overrideTitle: "Add New RabbitMQ ETL Task",
                alternativeTitles: ["Create RabbitMQ ETL Task"],
            }
        }),
        new leafMenuItem({
            route: 'databases/tasks/editAzureQueueStorageEtlTask',
            moduleId: require('viewmodels/database/tasks/editAzureQueueStorageEtlTask'),
            title: 'Azure Queue Storage ETL Task',
            nav: false,
            css: "icon-plus",
            dynamicHash: appUrls.editAzureQueueStorageEtlTaskUrl,
            itemRouteToHighlight: 'databases/tasks/ongoingTasks',
            search: {
                overrideTitle: "Add New Azure Queue Storage ETL Task",
                alternativeTitles: ["Create Azure Queue Storage ETL Task"],
            }
        }),
        new leafMenuItem({
            route: 'databases/tasks/editAmazonSqsEtlTask',
            moduleId: require('viewmodels/database/tasks/editAmazonSqsEtlTask'),
            title: 'Amazon SQS ETL Task',
            nav: false,
            css: "icon-plus",
            dynamicHash: appUrls.editAmazonSqsEtlTaskUrl,
            itemRouteToHighlight: 'databases/tasks/ongoingTasks',
            search: {
                overrideTitle: "Add New Amazon SQS ETL Task",
                alternativeTitles: ["Create Amazon SQS ETL Task"],
            }
        }),
        new leafMenuItem({
            route: 'databases/tasks/editEmbeddingsGenerationTask',
            moduleId: require('viewmodels/database/tasks/editEmbeddingsGenerationTask'),
            shardingMode: "allShards",
            title: 'Embeddings Generation Task',
            nav: false,
            css: "icon-plus",
            dynamicHash: appUrls.editEmbeddingsGenerationTaskUrl,
            itemRouteToHighlight: 'databases/tasks/ongoingTasks',
            search: {
                overrideTitle: "Add New Embeddings Generation Task",
                alternativeTitles: ["Create Embeddings Generation Task"],
            }
        }),
        new leafMenuItem({
            route: 'databases/tasks/editGenAiTask',
            moduleId: reactUtils.bridgeToReact(EditGenAiTask.default, "nonShardedView"),
            title: 'GenAI Task',
            nav: false,
            css: "icon-plus",
            dynamicHash: appUrls.editGenAiTaskUrl,
            itemRouteToHighlight: 'databases/tasks/ongoingTasks',
            search: {
                overrideTitle: "Add New GenAI Task",
                alternativeTitles: ["Create GenAI Task"],
            }
        }),
        new leafMenuItem({
            route: 'databases/tasks/editKafkaSinkTask',
            moduleId: require('viewmodels/database/tasks/editKafkaSinkTask'),
            title: 'Kafka Sink Task',
            nav: false,
            css: "icon-plus",
            dynamicHash: appUrls.editKafkaSinkTaskUrl,
            itemRouteToHighlight: 'databases/tasks/ongoingTasks',
            search: {
                overrideTitle: "Add New Kafka Sink Task",
                alternativeTitles: ["Create Kafka Sink Task"],
            }
        }),
        new leafMenuItem({
            route: 'databases/tasks/editRabbitMqSinkTask',
            moduleId: require('viewmodels/database/tasks/editRabbitMqSinkTask'),
            title: 'RabbitMQ Sink Task',
            nav: false,
            css: "icon-plus",
            dynamicHash: appUrls.editRabbitMqSinkTaskUrl,
            itemRouteToHighlight: 'databases/tasks/ongoingTasks',
            search: {
                overrideTitle: "Add New RabbitMQ Sink Task",
                alternativeTitles: ["Create RabbitMQ Sink Task"],
            }
        }),
        new leafMenuItem({
            route: 'databases/tasks/editAzureServiceBusSinkTask',
            moduleId: require('viewmodels/database/tasks/editAzureServiceBusSinkTask'),
            title: 'Azure Service Bus Sink Task',
            nav: false,
            css: "icon-plus",
            dynamicHash: appUrls.editAzureServiceBusSinkTaskUrl,
            itemRouteToHighlight: 'databases/tasks/ongoingTasks',
            search: {
                overrideTitle: "Add New Azure Service Bus Sink Task",
                alternativeTitles: ["Create Azure Service Bus Sink Task"],
            }
        }),
        new separatorMenuItem(),
        new leafMenuItem({
            route: 'databases/tasks/tasksErrors',
            moduleId: reactUtils.bridgeToReact(TasksErrorsPage.default, "nonShardedView"),
            shardingMode: "allShards",
            title: 'Task Errors',
            nav: true,
            css: 'icon-tasks-errors',
            dynamicHash: appUrls.tasksError,
            requiredAccess: "DatabaseReadWrite",
            badgeData: ko.pureComputed(() => { 
                return footer.default.stats() ? footer.default.stats().countOfEtlTasksErrors() + footer.default.stats().countOfAiTasksErrors() + footer.default.stats().countOfCdcSinkTasksErrors() : null;
            })
        }),
        new leafMenuItem({
            route: 'databases/tasks/editCdcSinkTask',
            moduleId: reactUtils.bridgeToReact(EditCdcSinkTask.default, "nonShardedView"),
            title: 'CDC Sink Task',
            nav: false,
            css: "icon-plus",
            dynamicHash: appUrls.editCdcSinkTaskUrl,
            itemRouteToHighlight: 'databases/tasks/ongoingTasks',
            search: {
                overrideTitle: "Add New CDC Sink Task",
                alternativeTitles: ["Create CDC Sink Task"],
            }
        }),
    ];

    return new intermediateMenuItem('Tasks', tasksItems, 'icon-tasks-menu');
}
