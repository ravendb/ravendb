using System;
using Raven.Client.Util;
using Sparrow.Json.Parsing;

namespace Raven.Server.NotificationCenter.Notifications
{
    public abstract class Notification
    {
        public const string ServerWide = null;

        public const string AllDatabases = "*";

        public const long UnsupportedReason = -1;

        protected Notification()
        {
            // for deserialization
        }
        
        protected Notification(NotificationType type, string database, DateTime? createdAt = null)
        {
            CreatedAt = createdAt ?? SystemTime.UtcNow;
            Type = type;
            Database = database;
        }

        public abstract string Id { get; }

        public DateTime CreatedAt { get; internal set; }

        public NotificationType Type { get; }

        /// <summary>
        /// The database this notification applies to
        /// null - server level
        /// * - applies to all dbs
        /// anything else - the db this applies to
        /// </summary>
        public string Database { get; }

        public string Title { get; protected internal set; }

        public string Message { get; protected internal set; }

        public bool IsPersistent { get; protected internal set; }
        
        public NotificationSeverity Severity { get; protected internal set; } = NotificationSeverity.None;

        public void RefreshCreatedAt()
        {
            CreatedAt = SystemTime.UtcNow;
        }

        public virtual DynamicJsonValue ToJson()
        {
            return new DynamicJsonValue
            {
                [nameof(Id)] = Id,
                [nameof(CreatedAt)] = CreatedAt,
                [nameof(Type)] = Type.ToString(),
                [nameof(Title)] = Title,
                [nameof(Message)] = Message,
                [nameof(Severity)] = Severity,
                [nameof(IsPersistent)] = IsPersistent,
                [nameof(Database)] = Database
            };
        }
        
        public long GetReasonLongValue()
        {
            var notificationReason = Type switch
            {
                NotificationType.PerformanceHint => (long)((PerformanceHint)this).Reason,
                NotificationType.AlertRaised => (long)((AlertRaised)this).Reason,
                _ => UnsupportedReason
            };
            
            return notificationReason;
        }
    }
}
