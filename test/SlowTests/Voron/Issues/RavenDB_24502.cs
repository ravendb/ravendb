using System.Collections.Generic;
using System.IO;
using FastTests.Voron;
using Sparrow;
using Sparrow.Backups;
using Tests.Infrastructure;
using Voron;
using Voron.Global;
using Voron.Impl.Backup;
using Voron.Impl.Journal;
using Voron.Util.Settings;
using Xunit;

namespace SlowTests.Voron.Issues;

public class RavenDB_24502(ITestOutputHelper output) : StorageTest(output)
{
    [RavenMultiplatformFact(RavenTestCategory.Voron | RavenTestCategory.BackupExportImport, RavenPlatform.Windows)]
    public unsafe void FullBackupDoesNotTakeFreeSpaceOfTheVolumeForHolesOfTheDataFile()
    {
        RequireFileBasedPager();
        Options.ManualFlushing = true;
        Options.ManualSyncing = true;

        const int Runs = 128;
        const int PagesPerRun = 256;

        var pages = new List<long>();
        using (var wtx = Env.WriteTransaction())
        {
            for (int i = 0; i < Runs; i++)
            {
                Page page = wtx.LowLevelTransaction.AllocatePage(PagesPerRun);
                page.Flags = PageFlags.Overflow | PageFlags.Single;
                page.OverflowSize = PagesPerRun * Constants.Storage.PageSize - PageHeader.SizeOf;
                Memory.Set(page.DataPointer, 1, page.OverflowSize);
                pages.Add(page.PageNumber);
            }

            wtx.Commit();
        }

        Env.FlushLogToDataFile();

        using (var wtx = Env.WriteTransaction())
        {
            foreach (long page in pages)
            {
                for (int j = 0; j < PagesPerRun; j++)
                    wtx.LowLevelTransaction.FreePage(page + j);
            }

            wtx.Commit();
        }

        Env.FlushLogToDataFile();

        using (var sync = new WriteAheadJournal.JournalApplicator.SyncOperation(Env.Journal.Applicator))
            Assert.True(sync.SyncDataFile());

        (long allocatedSize, long physicalSize) = Env.DataPager.GetFileSize(Env.CurrentStateRecord.DataPagerState);
        long holes = allocatedSize - physicalSize;
        Assert.InRange(holes, 200L * Constants.Size.Megabyte, allocatedSize);

        var drive = new DriveInfo(Path.GetPathRoot(Path.GetFullPath(DataDir))!);
        long freeBefore = drive.AvailableFreeSpace;

        BackupMethods.Full.ToFile(Env, new VoronPathSetting(DataDir).Combine("voron-test.backup"), SnapshotBackupCompressionAlgorithm.Zstd);

        long taken = freeBefore - drive.AvailableFreeSpace;
        Assert.InRange(taken, long.MinValue, holes / 2);
    }

    [RavenMultiplatformFact(RavenTestCategory.Voron | RavenTestCategory.BackupExportImport, RavenPlatform.Windows)]
    public unsafe void FullBackupCopiesTheDataOfChunkThatAlsoHasHole()
    {
        RequireFileBasedPager();
        Options.ManualFlushing = true;
        Options.ManualSyncing = true;

        const int Runs = 32;
        const int PagesPerRun = 251;
        const int CopyChunkSize = 16 * Constants.Storage.PageSize;

        var pages = new List<long>();
        using (var wtx = Env.WriteTransaction())
        {
            for (int i = 0; i < Runs; i++)
            {
                Page page = wtx.LowLevelTransaction.AllocatePage(PagesPerRun);
                page.Flags = PageFlags.Overflow | PageFlags.Single;
                page.OverflowSize = PagesPerRun * Constants.Storage.PageSize - PageHeader.SizeOf;
                Memory.Set(page.DataPointer, (byte)(i + 1), page.OverflowSize);
                pages.Add(page.PageNumber);
            }

            wtx.Commit();
        }

        Env.FlushLogToDataFile();

        using (var wtx = Env.WriteTransaction())
        {
            for (int i = 7; i < 20; i++)
            {
                for (int j = 0; j < PagesPerRun; j++)
                    wtx.LowLevelTransaction.FreePage(pages[i] + j);
            }

            wtx.Commit();
        }

        Env.FlushLogToDataFile();

        using (var sync = new WriteAheadJournal.JournalApplicator.SyncOperation(Env.Journal.Applicator))
            Assert.True(sync.SyncDataFile());

        (long holeStart, long holeSize) = Env.DataPager.GetNextSparseRegion(Env.CurrentStateRecord.DataPagerState, 0);
        Assert.NotEqual(-1, holeStart);
        Assert.NotEqual(0, (holeStart + holeSize) % CopyChunkSize);

        var dataDir = new VoronPathSetting(DataDir);
        BackupMethods.Full.ToFile(Env, dataDir.Combine("voron-test.backup"), SnapshotBackupCompressionAlgorithm.Zstd);
        BackupMethods.Full.Restore(dataDir.Combine("voron-test.backup"), dataDir.Combine("restored"));

        Assert.Equal(ReadAll(Path.Combine(DataDir, Constants.DatabaseFilename)), ReadAll(Path.Combine(DataDir, "restored", Constants.DatabaseFilename)));
    }

    private static byte[] ReadAll(string path)
    {
        using var file = new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.ReadWrite | FileShare.Delete);
        var bytes = new byte[file.Length];
        file.ReadExactly(bytes);
        return bytes;
    }
}
