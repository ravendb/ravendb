using Sparrow.Server.Utils;
using Tests.Infrastructure;
using Voron.Util.Settings;
using Xunit;
using Xunit.Abstractions;

namespace FastTests.Issues
{
    public class RavenDB_28485 : NoDisposalNeeded
    {
        public RavenDB_28485(ITestOutputHelper output) : base(output)
        {
        }

        [RavenMultiplatformFact(RavenTestCategory.Core | RavenTestCategory.BackupExportImport, RavenPlatform.Windows)]
        public void IsSubDirectory_WhenOnlyTheSubDirectoryGetsLongPathPrefix_ShouldReturnTrue()
        {
            // only the sub-directory crosses 260 characters and gets \\?\
            var root = new VoronPathSetting(@"C:\" + new string('a', 245));
            var subDirectory = root.Combine(@"Configuration\");

            Assert.False(root.FullPath.StartsWith(@"\\?\"), root.FullPath);
            Assert.True(subDirectory.FullPath.StartsWith(@"\\?\"), subDirectory.FullPath);

            Assert.True(PathUtil.IsSubDirectory(subDirectory.FullPath, root.FullPath));
            Assert.True(PathUtil.IsSubDirectory(subDirectory.Combine("Journals").FullPath, root.FullPath));
        }

        [RavenMultiplatformFact(RavenTestCategory.Core | RavenTestCategory.BackupExportImport, RavenPlatform.Windows)]
        public void IsSubDirectory_WithLongPathPrefix_ShouldStillRejectPathsOutsideTheRoot()
        {
            var root = new VoronPathSetting(@"C:\" + new string('a', 245));
            var sibling = new VoronPathSetting(@"C:\" + new string('b', 245)).Combine(@"Configuration\");
            var escaping = root.Combine(@"..\" + new string('c', 245) + @"\Configuration\");

            Assert.True(sibling.FullPath.StartsWith(@"\\?\"), sibling.FullPath);
            Assert.True(escaping.FullPath.StartsWith(@"\\?\"), escaping.FullPath);

            Assert.False(PathUtil.IsSubDirectory(sibling.FullPath, root.FullPath));
            Assert.False(PathUtil.IsSubDirectory(escaping.FullPath, root.FullPath));
        }

        [RavenMultiplatformFact(RavenTestCategory.Core | RavenTestCategory.BackupExportImport, RavenPlatform.Windows)]
        public void IsSubDirectory_WhenPathMeansSomethingElseWithoutLongPathPrefix_ShouldReturnFalse()
        {
            // trailing dot or space: a sibling of 'Root'
            Assert.False(PathUtil.IsSubDirectory(@"\\?\C:\Root.\x", @"C:\Root"));
            Assert.False(PathUtil.IsSubDirectory(@"\\?\C:\Root \x", @"C:\Root"));

            // '..' isn't resolved under \\?\
            Assert.False(PathUtil.IsSubDirectory(@"\\?\C:\Other\..\Root\x", @"C:\Root"));

            // not fully qualified without the prefix
            Assert.False(PathUtil.IsSubDirectory(@"\\?\Volume{00000000-0000-0000-0000-000000000000}\x", System.Environment.CurrentDirectory));

            // already normalized
            Assert.True(PathUtil.IsSubDirectory(@"\\?\C:\Root\x", @"C:\Root"));
            Assert.True(PathUtil.IsSubDirectory(@"\\?\C:\Root", @"C:\Root"));
        }

        [RavenMultiplatformFact(RavenTestCategory.Core | RavenTestCategory.BackupExportImport, RavenPlatform.Windows)]
        public void IsSubDirectory_WithLongUncPathPrefix_ShouldMatchTheUncRoot()
        {
            Assert.True(PathUtil.IsSubDirectory(@"\\?\UNC\server\share\data\db\Configuration", @"\\server\share\data\db"));
            Assert.True(PathUtil.IsSubDirectory(@"\\server\share\data\db\Configuration", @"\\?\UNC\server\share\data\db"));
            Assert.False(PathUtil.IsSubDirectory(@"\\?\UNC\server\share\data\other\Configuration", @"\\server\share\data\db"));
        }

        [RavenMultiplatformFact(RavenTestCategory.Core, RavenPlatform.Windows)]
        public void RemoveLongPathPrefixWindows_ShouldStripOnlyTheLongPathPrefix()
        {
            Assert.Equal(@"C:\data\db", DiskUtils.RemoveLongPathPrefixWindows(@"\\?\C:\data\db"));
            Assert.Equal(@"\\server\share\db", DiskUtils.RemoveLongPathPrefixWindows(@"\\?\UNC\server\share\db"));
            Assert.Equal(@"\\server\share\db", DiskUtils.RemoveLongPathPrefixWindows(@"\\?\unc\server\share\db"));
            Assert.Equal(@"C:\data\db", DiskUtils.RemoveLongPathPrefixWindows(@"C:\data\db"));
            Assert.Equal(@"\\server\share\db", DiskUtils.RemoveLongPathPrefixWindows(@"\\server\share\db"));
            Assert.Null(DiskUtils.RemoveLongPathPrefixWindows(null));
        }
    }
}
