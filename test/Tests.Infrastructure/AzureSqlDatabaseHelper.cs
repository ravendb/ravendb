namespace Tests.Infrastructure;

public static class AzureSqlDatabaseHelper
{
    private const string EnvironmentVariableNotFoundSkipMessage = $"'{RavenTestHelper.EnvironmentVariables.AzureSqlDatabaseConnectionStringEnvName}' environment variable not found.";

    public static bool ShouldSkip(out string skipMessage)
    {
        if (RavenTestHelper.EnvironmentVariables.SkipIntegrationTests)
        {
            skipMessage = RavenTestHelper.SkipIntegrationMessage;
            return true;
        }

        if (RavenTestHelper.EnvironmentVariables.HasAzureSqlDatabaseConnectionString == false)
        {
            skipMessage = EnvironmentVariableNotFoundSkipMessage;
            return true;
        }

        skipMessage = null;
        return false;
    }
}
