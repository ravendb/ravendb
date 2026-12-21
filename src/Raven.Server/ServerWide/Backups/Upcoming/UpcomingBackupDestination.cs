using System;
using System.Collections.Generic;
using System.Linq;
using Raven.Client.Documents.Operations.Backups;
using Sparrow.Json.Parsing;

namespace Raven.Server.ServerWide.Backups.Upcoming;

public sealed class UpcomingBackupDestination : IDynamicJson
{
    public string Type { get; set; }
    public string Location { get; set; }

    public DynamicJsonValue ToJson() =>
        new()
        {
            [nameof(Type)] = Type,
            [nameof(Location)] = Location
        };

    internal static List<UpcomingBackupDestination> GetDestinations(PeriodicBackupConfiguration configuration)
    {
        var destinations = new List<UpcomingBackupDestination>();

        if (BackupConfiguration.CanBackupUsing(configuration.LocalSettings))
            destinations.Add(Create(BackupConfiguration.BackupDestination.Local, configuration.LocalSettings.FolderPath));

        if (BackupConfiguration.CanBackupUsing(configuration.S3Settings))
            destinations.Add(Create(BackupConfiguration.BackupDestination.AmazonS3, configuration.S3Settings.BucketName, configuration.S3Settings.RemoteFolderName));

        if (BackupConfiguration.CanBackupUsing(configuration.GlacierSettings))
            destinations.Add(Create(BackupConfiguration.BackupDestination.AmazonGlacier, configuration.GlacierSettings.VaultName, configuration.GlacierSettings.RemoteFolderName));

        if (BackupConfiguration.CanBackupUsing(configuration.AzureSettings))
            destinations.Add(Create(BackupConfiguration.BackupDestination.Azure, configuration.AzureSettings.StorageContainer, configuration.AzureSettings.RemoteFolderName));

        if (BackupConfiguration.CanBackupUsing(configuration.GoogleCloudSettings))
            destinations.Add(Create(BackupConfiguration.BackupDestination.GoogleCloud, configuration.GoogleCloudSettings.BucketName, configuration.GoogleCloudSettings.RemoteFolderName));

        if (BackupConfiguration.CanBackupUsing(configuration.FtpSettings))
            destinations.Add(Create(BackupConfiguration.BackupDestination.FTP, RemoveUserInfo(configuration.FtpSettings.Url)));

        return destinations;
    }

    private static string RemoveUserInfo(string url)
    {
        if (string.IsNullOrWhiteSpace(url))
            return null;

        if (url.StartsWith("ftp://", StringComparison.OrdinalIgnoreCase) == false && url.StartsWith("ftps://", StringComparison.OrdinalIgnoreCase) == false)
            url = "ftp://" + url;

        if (Uri.TryCreate(url, UriKind.Absolute, out var uri) == false)
            return null;

        if (string.IsNullOrEmpty(uri.UserInfo))
            return url;

        return new UriBuilder(uri) { UserName = string.Empty, Password = string.Empty }.Uri.ToString();
    }

    private static UpcomingBackupDestination Create(BackupConfiguration.BackupDestination type, params string[] locationParts)
    {
        var parts = locationParts.Where(part => string.IsNullOrWhiteSpace(part) == false).ToList();

        return new UpcomingBackupDestination
        {
            Type = type.ToString(),
            Location = parts.Count switch
            {
                0 => null,
                1 => parts[0],
                _ => string.Join('/', parts.Select(part => part.Trim('/')))
            }
        };
    }
}
