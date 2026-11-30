using System;

namespace Raven.Client.Exceptions.Database;

public sealed class ConcurrentBackupsLimitReachedException : RavenException
{
    public ConcurrentBackupsLimitReachedException(string message)
        : base(message)
    {
    }

    public ConcurrentBackupsLimitReachedException(string message, Exception innerException)
        : base(message, innerException)
    {
    }
}
