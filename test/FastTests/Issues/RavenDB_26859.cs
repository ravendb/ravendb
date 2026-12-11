using System;
using Raven.Server.Config;
using Tests.Infrastructure;
using Xunit;

namespace FastTests.Issues
{
    public class RavenDB_26859 : NoDisposalNeeded
    {
        public RavenDB_26859(ITestOutputHelper output) : base(output)
        {
        }

        [RavenMultiplatformFact(RavenTestCategory.Configuration | RavenTestCategory.Voron, RavenPlatform.Linux)]
        public void DisablingIoRingUnderExplicitIoRingWriteModeFailsClearly()
        {
            var configuration = RavenConfiguration.CreateForServer(null);
            configuration.SetSetting(RavenConfiguration.GetKey(x => x.Storage.WriteMode), "IoRing");
            configuration.SetSetting(RavenConfiguration.GetKey(x => x.Storage.IoRingQueueSize), "-1");

            var error = Assert.Throws<InvalidOperationException>(() => configuration.Initialize());
            Assert.Contains("Auto", error.Message);
        }

        [RavenTheory(RavenTestCategory.Configuration | RavenTestCategory.Voron)]
        [InlineData("Auto", "-1")]
        [InlineData("Auto", "3")]
        [InlineData("FileIo", "-1")]
        [InlineData("FileIo", "3")]
        public void ValidIoRingConfigurationInitializes(string writeMode, string queueSize)
        {
            var configuration = RavenConfiguration.CreateForServer(null);
            configuration.SetSetting(RavenConfiguration.GetKey(x => x.Storage.WriteMode), writeMode);
            configuration.SetSetting(RavenConfiguration.GetKey(x => x.Storage.IoRingQueueSize), queueSize);

            configuration.Initialize();
        }

        [RavenMultiplatformFact(RavenTestCategory.Configuration | RavenTestCategory.Voron, RavenPlatform.Linux)]
        public void ValidIoRingWriteModeConfigurationInitializes()
        {
            var configuration = RavenConfiguration.CreateForServer(null);
            configuration.SetSetting(RavenConfiguration.GetKey(x => x.Storage.WriteMode), "IoRing");
            configuration.SetSetting(RavenConfiguration.GetKey(x => x.Storage.IoRingQueueSize), "1024");

            configuration.Initialize();
        }

        [RavenMultiplatformFact(RavenTestCategory.Configuration | RavenTestCategory.Voron, RavenPlatform.Windows | RavenPlatform.OsX)]
        public void IoRingWriteModeFailsClearlyOutsideLinux()
        {
            var configuration = RavenConfiguration.CreateForServer(null);
            configuration.SetSetting(RavenConfiguration.GetKey(x => x.Storage.WriteMode), "IoRing");

            var error = Assert.Throws<InvalidOperationException>(() => configuration.Initialize());
            Assert.Contains("Linux only", error.Message);
        }

        [RavenMultiplatformFact(RavenTestCategory.Configuration | RavenTestCategory.Voron, RavenPlatform.Windows)]
        public void VectoredFileIoWriteModeFailsClearlyOnWindows()
        {
            var configuration = RavenConfiguration.CreateForServer(null);
            configuration.SetSetting(RavenConfiguration.GetKey(x => x.Storage.WriteMode), "VectoredFileIo");

            var error = Assert.Throws<InvalidOperationException>(() => configuration.Initialize());
            Assert.Contains("not supported on Windows", error.Message);
        }

        [RavenMultiplatformFact(RavenTestCategory.Configuration | RavenTestCategory.Voron, RavenPlatform.Windows)]
        public void MmapWriteModeInitializesOnWindows()
        {
            var configuration = RavenConfiguration.CreateForServer(null);
            configuration.SetSetting(RavenConfiguration.GetKey(x => x.Storage.WriteMode), "Mmap");

            configuration.Initialize();
        }

        [RavenMultiplatformFact(RavenTestCategory.Configuration | RavenTestCategory.Voron, RavenPlatform.Linux | RavenPlatform.OsX)]
        public void MmapWriteModeFailsClearlyOutsideWindows()
        {
            var configuration = RavenConfiguration.CreateForServer(null);
            configuration.SetSetting(RavenConfiguration.GetKey(x => x.Storage.WriteMode), "Mmap");

            var error = Assert.Throws<InvalidOperationException>(() => configuration.Initialize());
            Assert.Contains("Windows only", error.Message);
        }
    }
}
