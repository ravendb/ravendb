using System;
using Sparrow.Logging;

namespace Raven.Server.ServerWide.Backups.Policies.Server;

public interface IServerBackupPolicy
{
    string Name { get; }

    LogLevel LogLevel { get; }

    DateTime? HeldUntil { get; }

    bool CanDoBackup(ServerStore serverStore, DateTime now, string databaseName, out string reason, out BackupDecisionCategory category);
}
