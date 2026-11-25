import EtlType = Raven.Client.Documents.Operations.ETL.EtlType;
import OngoingTaskType = Raven.Client.Documents.Operations.OngoingTasks.OngoingTaskType;
import OngoingTask = Raven.Client.Documents.Operations.OngoingTasks.OngoingTask;
import OngoingTaskQueueEtl = Raven.Client.Documents.Operations.OngoingTasks.OngoingTaskQueueEtl;
import assertUnreachable from "./assertUnreachable";
import OngoingTaskQueueSink = Raven.Client.Documents.Operations.OngoingTasks.OngoingTaskQueueSink;
import IconName from "typings/server/icons";

const SERVER_WIDE_TASK_NAME_PREFIX = "Server Wide";

export default class TaskUtils {
    static isServerWideTaskName(taskName: string): boolean {
        return taskName.startsWith(SERVER_WIDE_TASK_NAME_PREFIX);
    }

    static ongoingTaskToStudioTaskType(task: OngoingTask): StudioTaskType {
        if (task.TaskType === "QueueEtl") {
            const queueTask = task as OngoingTaskQueueEtl;
            switch (queueTask.BrokerType) {
                case "Kafka":
                    return "KafkaQueueEtl";
                case "RabbitMq":
                    return "RabbitQueueEtl";
                case "AzureQueueStorage":
                    return "AzureQueueStorageQueueEtl";
                case "AmazonSqs":
                    return "AmazonSqsQueueEtl";
                case "AzureServiceBus":
                    return "AzureServiceBusQueueSink";
                case "None":
                    throw new Error("Expected non-null BrokerType");
                default:
                    assertUnreachable(queueTask.BrokerType);
            }
        }

        if (task.TaskType === "QueueSink") {
            const queueTask = task as OngoingTaskQueueSink;
            switch (queueTask.BrokerType) {
                case "Kafka":
                    return "KafkaQueueSink";
                case "RabbitMq":
                    return "RabbitQueueSink";
                case "AmazonSqs":
                case "AzureQueueStorage":
                    throw new Error("Not yet supported");
                case "AzureServiceBus":
                    return "AzureServiceBusQueueSink";
                case "None":
                    throw new Error("Expected non-null BrokerType");
                default:
                    assertUnreachable(queueTask.BrokerType);
            }
        }

        return task.TaskType;
    }

    static queueTypeToStudioType(
        brokerType: Raven.Client.Documents.Operations.ETL.Queue.QueueBrokerType
    ): StudioQueueSinkType {
        switch (brokerType) {
            case "Kafka":
                return "KafkaQueueSink";
            case "RabbitMq":
                return "RabbitQueueSink";
            case "AzureQueueStorage":
            case "AmazonSqs":
                throw new Error("Not yet supported");
            case "AzureServiceBus":
                return "AzureServiceBusQueueSink";
            case "None":
                return null;
            default:
                assertUnreachable(brokerType);
        }
    }

    static studioTaskTypeToTaskType(type: StudioTaskType): OngoingTaskType {
        if (
            type === "KafkaQueueEtl" ||
            type === "RabbitQueueEtl" ||
            type === "AzureQueueStorageQueueEtl" ||
            type === "AmazonSqsQueueEtl"
        ) {
            return "QueueEtl";
        }

        if (type === "KafkaQueueSink" || type === "RabbitQueueSink" || type === "AzureServiceBusQueueSink") {
            return "QueueSink";
        }

        return type;
    }

    static etlTypeToStudioType(etlType: EtlType, etlSubType: string): StudioEtlType {
        if (etlType === "Queue") {
            switch (etlSubType) {
                case "Kafka":
                    return "Kafka";
                case "RabbitMq":
                    return "RabbitMQ";
                case "AmazonSqs":
                    return "AmazonSqs";
                case "AzureQueueStorage":
                    return "AzureQueueStorage";
            }
        }

        return etlType as StudioEtlType;
    }

    static etlTypeToTaskType(etlType: EtlType): OngoingTaskType {
        switch (etlType) {
            case "ElasticSearch":
                return "ElasticSearchEtl";
            case "Olap":
                return "OlapEtl";
            case "Raven":
                return "RavenEtl";
            case "Sql":
                return "SqlEtl";
            case "Snowflake":
                return "SnowflakeEtl";
            case "Queue":
                return "QueueEtl";
            case "EmbeddingsGeneration":
                return "EmbeddingsGeneration";
            case "GenAi":
                return "GenAi";
            default:
                throw new Error("Unknown etl type mapping: " + etlType);
        }
    }

    static studioEtlTypeToStudioTaskType(etlType: StudioEtlType): StudioTaskType {
        switch (etlType) {
            case "Raven":
                return "RavenEtl";
            case "Sql":
                return "SqlEtl";
            case "Snowflake":
                return "SnowflakeEtl";
            case "Olap":
                return "OlapEtl";
            case "ElasticSearch":
                return "ElasticSearchEtl";
            case "Kafka":
                return "KafkaQueueEtl";
            case "RabbitMQ":
                return "RabbitQueueEtl";
            case "AzureQueueStorage":
                return "AzureQueueStorageQueueEtl";
            case "AmazonSqs":
                return "AmazonSqsQueueEtl";
            case "EmbeddingsGeneration":
                return "EmbeddingsGeneration";
            case "GenAi":
                return "GenAi";
            default:
                return assertUnreachable(etlType);
        }
    }

    // Single source of truth for a task type's icon and display label. Covers the task types that
    // report errors (ETL, AI, CDC Sink); anything else (including an unresolved type) falls back
    // to a generic display.
    static studioTaskTypeToDisplay(type: StudioTaskType | undefined): { icon: IconName; label: string } {
        switch (type) {
            case "RavenEtl":
                return { icon: "ravendb-etl", label: "RavenDB ETL" };
            case "SqlEtl":
                return { icon: "sql-etl", label: "SQL ETL" };
            case "SnowflakeEtl":
                return { icon: "snowflake-etl", label: "Snowflake ETL" };
            case "OlapEtl":
                return { icon: "olap-etl", label: "OLAP ETL" };
            case "ElasticSearchEtl":
                return { icon: "elastic-search-etl", label: "ElasticSearch ETL" };
            case "KafkaQueueEtl":
                return { icon: "kafka-etl", label: "Kafka ETL" };
            case "RabbitQueueEtl":
                return { icon: "rabbitmq-etl", label: "RabbitMQ ETL" };
            case "AzureQueueStorageQueueEtl":
                return { icon: "azure-queue-storage-etl", label: "Azure Queue Storage ETL" };
            case "AmazonSqsQueueEtl":
                return { icon: "amazon-sqs-etl", label: "Amazon SQS ETL" };
            case "EmbeddingsGeneration":
                return { icon: "ai-etl", label: "Embeddings Generation" };
            case "GenAi":
                return { icon: "genai", label: "GenAI" };
            case "CdcSink":
                return { icon: "cdc-sink", label: "CDC Sink" };
            default:
                return { icon: "help", label: "Other" };
        }
    }

    static taskTypeToEtlType(taskType: OngoingTaskType): EtlType {
        switch (taskType) {
            case "RavenEtl":
                return "Raven";
            case "OlapEtl":
                return "Olap";
            case "ElasticSearchEtl":
                return "ElasticSearch";
            case "SqlEtl":
                return "Sql";
            case "SnowflakeEtl":
                return "Snowflake";
            case "QueueEtl":
                return "Queue";
            case "EmbeddingsGeneration":
                return "EmbeddingsGeneration";
            case "GenAi":
                return "GenAi";
            default:
                throw new Error("Unsupported task type: " + taskType);
        }
    }

    // copied from AiConnectionString.cs
    static getGeneratedIdentifier(name: string): string {
        if (!name || name.trim().length === 0) {
            return null;
        }

        let result = "";
        let lastWasHyphen = false;

        // Normalize to FormD to separate letters from their diacritics
        for (const c of name.normalize("NFD")) {
            // Check if character is a-z, 0-9
            if ((c >= "a" && c <= "z") || (c >= "0" && c <= "9")) {
                result += c;
                lastWasHyphen = false;
            }
            // Check if character is A-Z
            else if (c >= "A" && c <= "Z") {
                result += c.toLowerCase();
                lastWasHyphen = false;
            }
            // Add hyphen for any other character if we haven't just added one
            else if (!lastWasHyphen && result.length > 0) {
                result += "-";
                lastWasHyphen = true;
            }
        }

        // Trim any trailing hyphens
        result = result.replace(/-+$/, "");

        return result.length === 0 ? null : result;
    }
}
