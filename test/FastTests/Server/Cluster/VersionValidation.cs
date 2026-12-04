using System;
using System.Collections.Generic;
using System.Linq;
using System.Reflection;
using Raven.Server.ServerWide;
using Raven.Server.ServerWide.Commands;
using Raven.Server.ServerWide.Commands.Indexes;
using Xunit;
using Tests.Infrastructure;

namespace FastTests.Server.Cluster
{
    public class VersionValidation : RavenTestBase
    {
        public VersionValidation(ITestOutputHelper output) : base(output)
        {
        }

        [RavenFact(RavenTestCategory.Cluster)]
        public void AllClusterCommandsHasVersion()
        {
            List<Exception> exceptions = new List<Exception>();
            var assembly = typeof(Raven.Server.ServerWide.ServerStore).Assembly;
            foreach (var type in assembly.GetTypes())
            {
                var typeInfo = type;
                if (typeInfo.IsAbstract)
                    continue;

                if (typeInfo.IsSubclassOf(typeof(CommandBase)) == false)
                    continue;

                if (ClusterCommandsVersionManager.ClusterCommandsVersions.TryGetValue(type.Name, out int _))
                    continue;

                //Console.WriteLine($"[nameof({type.Name})] = 410,");

                exceptions.Add(new InvalidOperationException(
                    $"Missing version in '{nameof(ClusterCommandsVersionManager)}.{nameof(ClusterCommandsVersionManager.ClusterCommandsVersions)}' for the command '{type.Name}'."));
            }

            if (exceptions.Count == 0)
                return;

            throw new AggregateException(exceptions);
        }

        [RavenFact(RavenTestCategory.Cluster)]
        public void ModifyDatabaseSupportedFeaturesCommandRequires72_001()
        {
            Assert.Equal(72_001, ClusterCommandsVersionManager.ClusterCommandsVersions[nameof(ModifyDatabaseSupportedFeaturesCommand)]);

            var versionManager = new ClusterCommandsVersionManager();
            versionManager.SetClusterVersion(72_000);
            Assert.False(versionManager.CanPutCommand(nameof(ModifyDatabaseSupportedFeaturesCommand)));

            versionManager.SetClusterVersion(72_001);
            Assert.True(versionManager.CanPutCommand(nameof(ModifyDatabaseSupportedFeaturesCommand)));
        }

        [RavenFact(RavenTestCategory.Cluster)]
        public void ThisVersionSendsTheDeploymentRaftCommandIndex()
        {
            // otherwise the cluster version never reaches it, and the rules that depend on it never apply
            Assert.True(ClusterCommandsVersionManager.MyCommandsVersion >= PutRollingIndexCommand.DeploymentRaftCommandIndexVersion);
        }

        [RavenFact(RavenTestCategory.Cluster)]
        public void RenameIndexCommandRequires72_002()
        {
            Assert.Equal(72_002, ClusterCommandsVersionManager.ClusterCommandsVersions[nameof(RenameIndexCommand)]);

            var versionManager = new ClusterCommandsVersionManager();
            versionManager.SetClusterVersion(72_001);
            Assert.False(versionManager.CanPutCommand(nameof(RenameIndexCommand)));

            versionManager.SetClusterVersion(72_002);
            Assert.True(versionManager.CanPutCommand(nameof(RenameIndexCommand)));
        }

        [RavenFact(RavenTestCategory.Cluster)]
        public void AllClusterCommandHasCtor()
        {
            List<Exception> exceptions = new List<Exception>();

            var assembly = typeof(Raven.Server.ServerWide.ServerStore).Assembly;
            foreach (var type in assembly.GetTypes())
            {
                var typeInfo = type;
                if (typeInfo.IsAbstract)
                    continue;

                if (typeInfo.IsSubclassOf(typeof(CommandBase)) == false)
                    continue;

                var ctors = type
                    .GetConstructors(BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic);

                if(ctors.Length > 1)
                    continue;

                var ctor = ctors.FirstOrDefault(x => x.GetParameters().Length == 0);

                if (ctor == null)
                {
                    exceptions.Add(new InvalidOperationException(
                        $"Missing ctor for de-serialization in '{type.Name}' command."));
                    continue;
                }

                var instance = (CommandBase)Activator.CreateInstance(type);

                if (instance.UniqueRequestId == null)
                    exceptions.Add(new InvalidOperationException(
                        $"Missing ctor with {nameof(CommandBase.RaftCommandIndex)} in '{type.Name}' command."));
            }

            if (exceptions.Count == 0)
                return;

            throw new AggregateException(exceptions);
        }
    }
}
