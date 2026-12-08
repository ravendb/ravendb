/// <reference path="../../../typings/tsd.d.ts" />

import getOngoingTasksCommand from "commands/database/tasks/getOngoingTasksCommand";
import deleteOngoingTaskCommand from "commands/database/tasks/deleteOngoingTaskCommand";
import toggleOngoingTaskCommand from "commands/database/tasks/toggleOngoingTaskCommand";
import etlProgressCommand from "commands/database/tasks/etlProgressCommand";
import { OngoingTaskSharedInfo } from "../models/tasks";
import TaskUtils from "../utils/TaskUtils";
import getManualBackupCommand from "commands/database/tasks/getManualBackupCommand";
import getPeriodicBackupStatusCommand from "commands/database/tasks/getPeriodicBackupStatusCommand";
import getPeriodicBackupConfigurationCommand from "commands/database/tasks/getPeriodicBackupConfigurationCommand";
import getPeriodicBackupConfigCommand from "commands/database/tasks/getPeriodicBackupConfigCommand";
import savePeriodicBackupConfigurationCommand from "commands/database/tasks/savePeriodicBackupConfigurationCommand";
import backupNowManualCommand from "commands/database/tasks/backupNowManualCommand";
import getCronExpressionOccurrenceCommand from "commands/database/tasks/getCronExpressionOccurrenceCommand";
import getOngoingTaskInfoCommand from "commands/database/tasks/getOngoingTaskInfoCommand";
import getSubscriptionConnectionDetailsCommand from "commands/database/tasks/getSubscriptionConnectionDetailsCommand";
import dropSubscriptionConnectionCommand from "commands/database/tasks/dropSubscriptionConnectionCommand";
import createSampleDataClassCommand from "commands/database/studio/createSampleDataClassCommand";
import createSampleDataCommand from "commands/database/studio/createSampleDataCommand";
import getCollectionsStatsCommand from "commands/database/documents/getCollectionsStatsCommand";
import collectionsStats from "models/database/documents/collectionsStats";
import getDatabaseForStudioCommand from "commands/resources/getDatabaseForStudioCommand";
import testClusterNodeConnectionCommand from "commands/database/cluster/testClusterNodeConnectionCommand";
import testElasticSearchNodeConnectionCommand from "commands/database/cluster/testElasticSearchNodeConnectionCommand";
import testKafkaServerConnectionCommand from "commands/database/cluster/testKafkaServerConnectionCommand";
import testRabbitMqServerConnectionCommand from "commands/database/cluster/testRabbitMqServerConnectionCommand";
import testSqlConnectionStringCommand from "commands/database/cluster/testSqlConnectionStringCommand";
import deleteConnectionStringCommand from "commands/database/settings/deleteConnectionStringCommand";
import getConnectionStringsCommand from "commands/database/settings/getConnectionStringsCommand";
import saveConnectionStringCommand from "commands/database/settings/saveConnectionStringCommand";
import getServerWideConnectionStringsCommand from "commands/serverWide/connectionStrings/getServerWideConnectionStringsCommand";
import saveServerWideConnectionStringCommand from "commands/serverWide/connectionStrings/saveServerWideConnectionStringCommand";
import deleteServerWideConnectionStringCommand from "commands/serverWide/connectionStrings/deleteServerWideConnectionStringCommand";
import testServerWideSqlConnectionStringCommand from "commands/serverWide/connectionStrings/testServerWideSqlConnectionStringCommand";
import testServerWideSnowflakeConnectionStringCommand from "commands/serverWide/connectionStrings/testServerWideSnowflakeConnectionStringCommand";
import testServerWideElasticSearchNodeConnectionCommand from "commands/serverWide/connectionStrings/testServerWideElasticSearchNodeConnectionCommand";
import testServerWideKafkaServerConnectionCommand from "commands/serverWide/connectionStrings/testServerWideKafkaServerConnectionCommand";
import testServerWideRabbitMqServerConnectionCommand from "commands/serverWide/connectionStrings/testServerWideRabbitMqServerConnectionCommand";
import testServerWideAzureQueueStorageServerConnectionCommand from "commands/serverWide/connectionStrings/testServerWideAzureQueueStorageServerConnectionCommand";
import testServerWideAmazonSqsServerConnectionCommand from "commands/serverWide/connectionStrings/testServerWideAmazonSqsServerConnectionCommand";
import testServerWideAzureServiceBusServerConnectionCommand from "commands/serverWide/connectionStrings/testServerWideAzureServiceBusServerConnectionCommand";
import testServerWideAiConnectionStringCommand from "commands/serverWide/connectionStrings/testServerWideAiConnectionStringCommand";
import { ConnectionStringDto } from "components/pages/database/settings/connectionStrings/connectionStringsTypes";
import getFolderPathOptionsCommand from "commands/resources/getFolderPathOptionsCommand";
import getBackupLocationCommand from "commands/database/tasks/getBackupLocationCommand";
import testAzureQueueStorageServerConnectionCommand from "commands/database/cluster/testAzureQueueStorageServerConnectionCommand";
import testAzureServiceBusServerConnectionCommand from "commands/database/cluster/testAzureServiceBusServerConnectionCommand";
import replicationProgressCommand from "commands/database/tasks/replicationProgressCommand";
import internalReplicationProgressCommand from "commands/database/tasks/internalReplicationProgressCommand";
import testSnowflakeConnectionStringCommand from "commands/database/cluster/testSnowflakeConnectionStringCommand";
import testAmazonSqsServerConnectionCommand from "commands/database/cluster/testAmazonSqsServerConnectionCommand";
import testAiConnectionStringCommand from "commands/database/cluster/testAiConnectionStringCommand";
import saveEtlTaskCommand from "commands/database/tasks/saveEtlTaskCommand";
import testGenAiCommand from "commands/database/tasks/testGenAiCommand";
import geAiModelsCommand from "commands/database/tasks/geAiModelsCommand";
import getJsonSchemaFromSampleObjectCommand from "commands/database/tasks/getJsonSchemaFromSampleObjectCommand";
import getTaskErrorsCommand from "commands/database/tasks/getTaskErrorsCommand";
import getEtlStatsCommand from "commands/database/tasks/getEtlStatsCommand";
import deleteTaskErrorsCommand from "commands/database/tasks/deleteTaskErrorsCommand";
import retryBatchEtlCommand from "commands/database/tasks/retryBatchEtlCommand";
import testCdcSinkCommand from "commands/database/tasks/testCdcSinkCommand";
import saveCdcSinkTaskCommand from "commands/database/tasks/saveCdcSinkTaskCommand";
import getCdcSinkTaskSchemaCommand from "commands/database/tasks/getCdcSinkTaskSchemaCommand";
import verifyCdcSinkCommand from "commands/database/tasks/verifyCdcSinkCommand";
import assertUnreachable from "components/utils/assertUnreachable";
import importDatabaseFromFileCommand = require("commands/database/studio/importDatabaseFromFileCommand");
import importFromCsvCommand = require("commands/database/studio/importFromCsvCommand");
import validateSmugglerOptionsCommand = require("commands/database/studio/validateSmugglerOptionsCommand");
import getNextOperationIdCommand = require("commands/database/studio/getNextOperationIdCommand");
import getMigratedServerUrlsCommand = require("commands/database/studio/getMigratedServerUrlsCommand");
import getRemoteServerVersionWithDatabasesCommand = require("commands/database/studio/getRemoteServerVersionWithDatabasesCommand");
import migrateRavenDbDatabaseCommand = require("commands/database/studio/migrateRavenDbDatabaseCommand");

export default class TasksService {
    async getOngoingTasks(databaseName: string, location: databaseLocationSpecifier) {
        return new getOngoingTasksCommand(databaseName, location).execute();
    }

    async dropSubscription(
        databaseName: string,
        taskId: number,
        taskName: string,
        nodeTag: string = undefined,
        workerId: string = null
    ) {
        return new dropSubscriptionConnectionCommand(databaseName, taskId, taskName, nodeTag, workerId).execute();
    }

    async getSubscriptionTaskInfo(
        databaseName: string,
        taskId: number,
        taskName: string,
        nodeTag?: string
    ): Promise<Raven.Client.Documents.Operations.OngoingTasks.OngoingTaskSubscription> {
        return getOngoingTaskInfoCommand.forSubscription(databaseName, taskId, taskName, nodeTag).execute();
    }

    async getSubscriptionConnectionDetails(databaseName: string, taskId: number, taskName: string, nodeTag: string) {
        return new getSubscriptionConnectionDetailsCommand(databaseName, taskId, taskName, nodeTag).execute();
    }

    async deleteOngoingTask(databaseName: string, task: OngoingTaskSharedInfo) {
        const taskType = TaskUtils.studioTaskTypeToTaskType(task.taskType);
        return new deleteOngoingTaskCommand(databaseName, taskType, task.taskId, task.taskName).execute();
    }

    async toggleOngoingTask(databaseName: string, task: OngoingTaskSharedInfo, enable: boolean) {
        const taskType = TaskUtils.studioTaskTypeToTaskType(task.taskType);
        return new toggleOngoingTaskCommand(databaseName, taskType, task.taskId, task.taskName, !enable).execute();
    }

    async getEtlProgress(databaseName: string, location: databaseLocationSpecifier) {
        return new etlProgressCommand(databaseName, location, false).execute();
    }

    async getReplicationProgress(databaseName: string, location: databaseLocationSpecifier) {
        return new replicationProgressCommand(databaseName, location, false).execute();
    }

    async getInternalReplicationProgress(databaseName: string, location: databaseLocationSpecifier) {
        return new internalReplicationProgressCommand(databaseName, location, false).execute();
    }

    async getManualBackup(databaseName: string) {
        return new getManualBackupCommand(databaseName).execute();
    }

    async getPeriodicBackupStatus(...args: ConstructorParameters<typeof getPeriodicBackupStatusCommand>) {
        return new getPeriodicBackupStatusCommand(...args).execute();
    }

    async getPeriodicBackupConfiguration(...args: ConstructorParameters<typeof getPeriodicBackupConfigurationCommand>) {
        return new getPeriodicBackupConfigurationCommand(...args).execute();
    }

    async getPeriodicBackupServerLimits(...args: ConstructorParameters<typeof getPeriodicBackupConfigCommand>) {
        return new getPeriodicBackupConfigCommand(...args).execute();
    }

    async savePeriodicBackupConfiguration(
        ...args: ConstructorParameters<typeof savePeriodicBackupConfigurationCommand>
    ) {
        return new savePeriodicBackupConfigurationCommand(...args).execute();
    }

    async startManualBackup(...args: ConstructorParameters<typeof backupNowManualCommand>) {
        return new backupNowManualCommand(...args).execute();
    }

    async getCronExpressionOccurrence(...args: ConstructorParameters<typeof getCronExpressionOccurrenceCommand>) {
        return new getCronExpressionOccurrenceCommand(...args).execute();
    }

    async getCdcSinkTaskInfo(...args: Parameters<typeof getOngoingTaskInfoCommand.forCdcSink>) {
        return getOngoingTaskInfoCommand.forCdcSink(...args).execute();
    }

    async getSampleDataClasses(databaseName: string): Promise<string> {
        return new createSampleDataClassCommand(databaseName).execute();
    }

    async createSampleData(databaseName: string): Promise<void> {
        return new createSampleDataCommand(databaseName).execute();
    }

    async getDatabaseForStudio(databaseName: string) {
        return new getDatabaseForStudioCommand(databaseName).execute();
    }

    async fetchCollectionsStats(databaseName: string): Promise<collectionsStats> {
        return new getCollectionsStatsCommand(databaseName).execute();
    }

    async getConnectionStrings(databaseName: string) {
        return new getConnectionStringsCommand(databaseName).execute();
    }

    async saveConnectionString(databaseName: string, connectionString: ConnectionStringDto) {
        return new saveConnectionStringCommand(databaseName, connectionString).execute();
    }

    async deleteConnectionString(...args: ConstructorParameters<typeof deleteConnectionStringCommand>) {
        return new deleteConnectionStringCommand(...args).execute();
    }

    async getServerWideConnectionStrings() {
        return new getServerWideConnectionStringsCommand().execute();
    }

    async saveServerWideConnectionString(...args: ConstructorParameters<typeof saveServerWideConnectionStringCommand>) {
        return new saveServerWideConnectionStringCommand(...args).execute();
    }

    async deleteServerWideConnectionString(
        ...args: ConstructorParameters<typeof deleteServerWideConnectionStringCommand>
    ) {
        return new deleteServerWideConnectionStringCommand(...args).execute();
    }

    async testServerWideSqlConnectionString(
        ...args: ConstructorParameters<typeof testServerWideSqlConnectionStringCommand>
    ) {
        return new testServerWideSqlConnectionStringCommand(...args).execute();
    }

    async testServerWideSnowflakeConnectionString(
        ...args: ConstructorParameters<typeof testServerWideSnowflakeConnectionStringCommand>
    ) {
        return new testServerWideSnowflakeConnectionStringCommand(...args).execute();
    }

    async testServerWideElasticSearchNodeConnection(
        ...args: ConstructorParameters<typeof testServerWideElasticSearchNodeConnectionCommand>
    ) {
        return new testServerWideElasticSearchNodeConnectionCommand(...args).execute();
    }

    async testServerWideKafkaServerConnection(
        ...args: ConstructorParameters<typeof testServerWideKafkaServerConnectionCommand>
    ) {
        return new testServerWideKafkaServerConnectionCommand(...args).execute();
    }

    async testServerWideRabbitMqServerConnection(
        ...args: ConstructorParameters<typeof testServerWideRabbitMqServerConnectionCommand>
    ) {
        return new testServerWideRabbitMqServerConnectionCommand(...args).execute();
    }

    async testServerWideAzureQueueStorageServerConnection(
        ...args: ConstructorParameters<typeof testServerWideAzureQueueStorageServerConnectionCommand>
    ) {
        return new testServerWideAzureQueueStorageServerConnectionCommand(...args).execute();
    }

    async testServerWideAmazonSqsServerConnection(
        ...args: ConstructorParameters<typeof testServerWideAmazonSqsServerConnectionCommand>
    ) {
        return new testServerWideAmazonSqsServerConnectionCommand(...args).execute();
    }

    async testServerWideAzureServiceBusServerConnection(
        ...args: ConstructorParameters<typeof testServerWideAzureServiceBusServerConnectionCommand>
    ) {
        return new testServerWideAzureServiceBusServerConnectionCommand(...args).execute();
    }

    async testServerWideAiConnectionString(
        ...args: ConstructorParameters<typeof testServerWideAiConnectionStringCommand>
    ) {
        return new testServerWideAiConnectionStringCommand(...args).execute();
    }

    async testClusterNodeConnection(serverUrl: string, databaseName?: string, bidirectional = true) {
        return new testClusterNodeConnectionCommand(serverUrl, databaseName, bidirectional).execute();
    }

    async testSqlConnectionString(databaseName: string, connectionString: string, factoryName: string) {
        return new testSqlConnectionStringCommand(databaseName, connectionString, factoryName).execute();
    }

    async testSnowflakeConnectionString(databaseName: string, connectionString: string) {
        return new testSnowflakeConnectionStringCommand(databaseName, connectionString).execute();
    }

    async testRabbitMqServerConnection(databaseName: string, connectionString: string) {
        return new testRabbitMqServerConnectionCommand(databaseName, connectionString).execute();
    }

    async testAzureQueueStorageServerConnection(
        databaseName: string,
        authentication: Raven.Client.Documents.Operations.ETL.Queue.AzureQueueStorageConnectionSettings
    ) {
        return new testAzureQueueStorageServerConnectionCommand(databaseName, authentication).execute();
    }

    async testAzureServiceBusServerConnection(
        databaseName: string,
        settings: Raven.Client.Documents.Operations.ETL.Queue.AzureServiceBusConnectionSettings
    ) {
        return new testAzureServiceBusServerConnectionCommand(databaseName, settings).execute();
    }

    async testAmazonSqsServerConnection(
        databaseName: string,
        authentication: Raven.Client.Documents.Operations.ETL.Queue.AmazonSqsConnectionSettings
    ) {
        return new testAmazonSqsServerConnectionCommand(databaseName, authentication).execute();
    }

    async testKafkaServerConnection(
        databaseName: string,
        bootstrapServers: string,
        useServerCertificate: boolean,
        connectionOptionsDto: {
            [optionKey: string]: string;
        }
    ) {
        return new testKafkaServerConnectionCommand(
            databaseName,
            bootstrapServers,
            useServerCertificate,
            connectionOptionsDto
        ).execute();
    }

    async testElasticSearchNodeConnection(
        databaseName: string,
        serverUrl: string,
        authenticationDto: Raven.Client.Documents.Operations.ETL.ElasticSearch.Authentication
    ) {
        return new testElasticSearchNodeConnectionCommand(databaseName, serverUrl, authenticationDto).execute();
    }

    async getLocalFolderPathOptions(path: string, databaseName: string) {
        return getFolderPathOptionsCommand.forServerLocal(path, true, null, databaseName).execute();
    }

    async getBackupLocation(path: string, databaseName: string) {
        return new getBackupLocationCommand(path, databaseName).execute();
    }

    async testAiConnectionString(...args: ConstructorParameters<typeof testAiConnectionStringCommand>) {
        return new testAiConnectionStringCommand(...args).execute();
    }

    async getGenAiTaskInfo(...args: Parameters<typeof getOngoingTaskInfoCommand.forGenAi>) {
        return getOngoingTaskInfoCommand.forGenAi(...args).execute();
    }

    async getEtlTaskInfo(databaseName: string, etlType: Raven.Client.Documents.Operations.ETL.EtlType, taskId: number) {
        switch (etlType) {
            case "Raven":
                return getOngoingTaskInfoCommand.forRavenEtl(databaseName, taskId).execute();
            case "Sql":
                return getOngoingTaskInfoCommand.forSqlEtl(databaseName, taskId).execute();
            case "Snowflake":
                return getOngoingTaskInfoCommand.forSnowflakeEtl(databaseName, taskId).execute();
            case "Olap":
                return getOngoingTaskInfoCommand.forOlapEtl(databaseName, taskId).execute();
            case "ElasticSearch":
                return getOngoingTaskInfoCommand.forElasticSearchEtl(databaseName, taskId).execute();
            case "Queue":
                return getOngoingTaskInfoCommand.forQueueEtl(databaseName, taskId).execute();
            case "EmbeddingsGeneration":
                return getOngoingTaskInfoCommand.forEmbeddingsGeneration(databaseName, taskId).execute();
            case "GenAi":
                return getOngoingTaskInfoCommand.forGenAi(databaseName, taskId).execute();
            default:
                return assertUnreachable(etlType);
        }
    }

    async saveGenAiTask(...args: Parameters<typeof saveEtlTaskCommand.forGenAi>) {
        return saveEtlTaskCommand.forGenAi(...args).execute();
    }

    async testGenAi(...args: ConstructorParameters<typeof testGenAiCommand>) {
        return new testGenAiCommand(...args).execute();
    }

    async getAiModels(...args: ConstructorParameters<typeof geAiModelsCommand>) {
        return new geAiModelsCommand(...args).execute();
    }

    async getJsonSchemaFromSampleObject(...args: ConstructorParameters<typeof getJsonSchemaFromSampleObjectCommand>) {
        return new getJsonSchemaFromSampleObjectCommand(...args).execute();
    }

    async getTaskErrors(...args: ConstructorParameters<typeof getTaskErrorsCommand>) {
        return new getTaskErrorsCommand(...args).execute();
    }

    async getEtlStats(...args: ConstructorParameters<typeof getEtlStatsCommand>) {
        return new getEtlStatsCommand(...args).execute();
    }

    async deleteTaskErrors(...args: ConstructorParameters<typeof deleteTaskErrorsCommand>) {
        return new deleteTaskErrorsCommand(...args).execute();
    }

    async retryBatch(...args: ConstructorParameters<typeof retryBatchEtlCommand>) {
        return new retryBatchEtlCommand(...args).execute();
    }

    async testCdcSink(...args: ConstructorParameters<typeof testCdcSinkCommand>) {
        return new testCdcSinkCommand(...args).execute();
    }

    async saveCdcSinkTask(...args: ConstructorParameters<typeof saveCdcSinkTaskCommand>) {
        return new saveCdcSinkTaskCommand(...args).execute();
    }

    async getCdcSinkTaskSchema(...args: ConstructorParameters<typeof getCdcSinkTaskSchemaCommand>) {
        return new getCdcSinkTaskSchemaCommand(...args).execute();
    }

    async verifyCdcSink(...args: ConstructorParameters<typeof verifyCdcSinkCommand>) {
        return new verifyCdcSinkCommand(...args).execute();
    }

    async validateSmugglerOptions(...args: ConstructorParameters<typeof validateSmugglerOptionsCommand>) {
        return new validateSmugglerOptionsCommand(...args).execute();
    }

    async getNextOperationId(...args: ConstructorParameters<typeof getNextOperationIdCommand>) {
        return new getNextOperationIdCommand(...args).execute();
    }

    async importDatabaseFromFile(...args: ConstructorParameters<typeof importDatabaseFromFileCommand>) {
        return new importDatabaseFromFileCommand(...args).execute();
    }

    async importCollectionFromCsv(...args: ConstructorParameters<typeof importFromCsvCommand>) {
        return new importFromCsvCommand(...args).execute();
    }

    async getMigratedServerUrls(...args: ConstructorParameters<typeof getMigratedServerUrlsCommand>) {
        return new getMigratedServerUrlsCommand(...args).execute();
    }

    async getRemoteServerBuildInfo(...args: ConstructorParameters<typeof getRemoteServerVersionWithDatabasesCommand>) {
        return new getRemoteServerVersionWithDatabasesCommand(...args).execute();
    }

    async migrateRavenDbDatabase(...args: ConstructorParameters<typeof migrateRavenDbDatabaseCommand>) {
        return new migrateRavenDbDatabaseCommand(...args).execute();
    }
}
