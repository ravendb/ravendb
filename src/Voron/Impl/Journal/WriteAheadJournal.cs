using System;
using System.Buffers;
using System.Collections.Concurrent;
using System.Collections.Frozen;
using System.Collections.Generic;
using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.IO;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Runtime.ExceptionServices;
using System.Runtime.InteropServices;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Sparrow;
using Sparrow.Binary;
using Sparrow.Compression;
using Sparrow.Logging;
using Sparrow.Platform;
using Sparrow.Server;
using Sparrow.Server.Exceptions;
using Sparrow.Server.Logging;
using Sparrow.Server.LowMemory;
using Sparrow.Server.Meters;
using Sparrow.Server.Platform;
using Sparrow.Server.Utils;
using Sparrow.Utils;
using Sparrow.Server.Utils.VxSort;
using Sparrow.Threading;
using Voron.Data.BTrees;
using Voron.Exceptions;
using Voron.Impl.FileHeaders;
using Voron.Impl.Paging;
using Voron.Impl.Scratch;
using Voron.Logging;
using Voron.Util;
using Voron.Util.PFor;
using Constants = Voron.Global.Constants;
using NativeMemory = Sparrow.Utils.NativeMemory;

namespace Voron.Impl.Journal
{
    [SuppressMessage("CancellationToken", "RDB0007:CancellationToken must be a last argument")]
    public sealed unsafe class WriteAheadJournal : IDisposable
    {
        private readonly StorageEnvironment _env;
        public SharedJournalState SharedJournalState = new ();

        public record JournalStateRecord(
            LowLevelTransaction Transaction,
            TaskCompletionSource Tcs,
            Pal.journal_entry Entry);

        private long _currentJournalFileSize;
        private DateTime _lastFile;

        private long _journalIndex = -1;

        public long CurrentJournalIndex => _journalIndex;
        
        private readonly WriteAheadJournal.JournalApplicator _journalApplicator;

        private ImmutableAppendOnlyList<JournalFile> _files = ImmutableAppendOnlyList<JournalFile>.Empty;
        internal JournalFile CurrentFile;

        private readonly HeaderAccessor _headerAccessor;
        private Pager _compressionPager;
        private Pager.State _compressionPagerState;
        private long _compressionPagerCounter;

        private readonly DiffPages _diffPage = new DiffPages();
        private readonly RavenLogger _logger;

        private readonly object _writeLock = new object();
        private readonly JournalWritePipeline _writePipeline;

        // write lock only - the acks of the journal write that is being assembled
        private readonly List<LowLevelTransaction> _transactionsForCurrentWrite = [];
        private int _maxNumberOfPagesRequiredForCompressionBuffer;
        private int _numberOfUsedCompressionBufferPagesSinceZeroing;

        private readonly DisposeOnce<SingleAttempt> _disposeRunner;

        internal static readonly TimeSpan CompressionPagerSwapWaitTime = TimeSpan.FromSeconds(5);

        public class LinkedJournalsRecord : IDisposable
        {
            public static readonly Guid LinkedJournalId = new("66d2ff9c-6251-462c-bde5-e05ba50110cf");
            public static readonly long TransactionIdMarker = MemoryMarshal.Read<long>("LinkJrnl"u8);
            
            private byte* _buffer;
            private int _bufferSize;
            private NativeMemory.ThreadStats _threadStats;
            private readonly List<string> _paths = new();
            private readonly List<Guid> _journalIds = new();
            private int _linksDataSize;
            private readonly Dictionary<string, long> _lastCreatedJournals = []; // write tx lock only
            // marked under the flushing lock, read under the write tx lock, the two overlap (see _journalsToDelete)
            private readonly ConcurrentDictionary<string, long> _lastSyncedJournals = new();

            public void Add(string relativePath, Guid journalId)
            {
                _paths.Add(relativePath);
                _journalIds.Add(journalId);

                _linksDataSize += relativePath.Length + sizeof(Guid);
            }
            
            public void RegisterNewJournal(string journal, long number) => _lastCreatedJournals[journal] =  number;

            // The links recorded in journals up to lastJournal must be durable before those journals are deleted.
            // Returns each folder that may hold such a link with the latest journal linked into it.
            public List<(string Path, long Journal)> GetFoldersToSync(long lastJournal)
            {
                List<(string Path, long Journal)> folders = null;
                foreach ((string path, long created) in _lastCreatedJournals)
                {
                    long synced = _lastSyncedJournals.GetValueOrDefault(path, -1);
                    if (synced >= created || synced >= lastJournal)
                        continue;

                    folders ??= [];
                    folders.Add((path, created));
                }
                return folders;
            }

            // only after the folders were fsynced, a flush state may be replaced before its sync runs
            public void MarkFoldersSynced(List<(string Path, long Journal)> folders)
            {
                foreach ((string path, long journal) in folders)
                {
                    _lastSyncedJournals[path] = journal; // syncs run one at a time, each with a newer flush state, so this never goes backwards
                }
            }
            
            public bool HasEntries => _paths.Count > 0;

            public Pal.journal_entry CreateEntry()
            {
                int reqSize = checked(
                    Encoding.UTF8.GetMaxByteCount(_linksDataSize) + _paths.Count + sizeof(TransactionHeader)
                );
                if (reqSize > _bufferSize)
                {
                    if(_buffer is not null)
                        PlatformSpecific.NativeMemory.Free4KbAlignedMemory(_buffer, _bufferSize, _threadStats);

                    _bufferSize = ((reqSize - 1) / 4096 + 1) * 4096;
                    _buffer = PlatformSpecific.NativeMemory.Allocate4KbAlignedMemory(_bufferSize, out _threadStats);
                }

                Memory.Set(_buffer, 0, sizeof(TransactionHeader));
                var header = (TransactionHeader*)_buffer;
                header->JournalId = LinkedJournalId;
                header->Flags = TransactionPersistenceModeFlags.LinkedJournalsRecord;
                header->HeaderMarker = Constants.TransactionHeaderMarker;
                header->TransactionId = TransactionIdMarker;
                header->PageCount = _paths.Count;
                header->TxMarker = TransactionMarker.Commit;
                header->CompressedSize = -1;

                var data = _buffer + sizeof(TransactionHeader);
                int usableBufferSize = _bufferSize - sizeof(TransactionHeader);
                var span = new Span<byte>(data, usableBufferSize);
                for (int index = 0; index < _paths.Count; index++)
                {
                    var path = _paths[index];
                    var journalId = _journalIds[index];

                    MemoryMarshal.Cast<Guid, byte>(new Span<Guid>(ref journalId)).CopyTo(span);
                    span = span[sizeof(Guid)..];

                    int written = Encoding.UTF8.GetBytes(path, span);
                    span[written] = 0;
                    span = span[(written + 1)..];
                }

                var dataSize = usableBufferSize - span.Length;
                header->UncompressedSize = dataSize;
                header->Hash = Hashing.XXHash64.Calculate(data, dataSize, (ulong)header->TransactionId);
                
                _paths.Clear();
                _journalIds.Clear();
                _linksDataSize = 0;
                
                var actualSize = header->UncompressedSize + sizeof(TransactionHeader);
                return new Pal.journal_entry
                {
                    Base = header,
                    NumberOf4Kbs = ((actualSize - 1) / 4096 + 1) 
                };
            }

            public void Dispose()
            {
                if(_buffer is not null)
                    PlatformSpecific.NativeMemory.Free4KbAlignedMemory(_buffer, _bufferSize, _threadStats);
                _buffer = null;
            }
        }

        public class JournalHeaderRecord : IDisposable
        {
            public static readonly long TransactionIdMarker = MemoryMarshal.Read<long>("JrnlHead"u8);

            /// <summary>
            /// The record always occupies exactly this much of the start of a journal file, so it is
            /// both what a new journal must be sized for on top of its first batch, and where the
            /// first transaction of the file is written.
            /// </summary>
            public const int SizeIn4Kb = 1;

            private byte* _buffer;
            private NativeMemory.ThreadStats _threadStats;
            private const int BufferSize = SizeIn4Kb * 4 * Constants.Size.Kilobyte;

            /// <summary>
            /// Record a Guid whenever we create / recycle a journal file. We XOR that value with the transaction 
            /// ids, ensuring that we discard old transactions on journal recycle.
            /// </summary>
            public Pal.journal_entry CreateEntry(Guid incarnation)
            {
                if (_buffer == null)
                    _buffer = PlatformSpecific.NativeMemory.Allocate4KbAlignedMemory(BufferSize, out _threadStats);

                Memory.Set(_buffer, 0, BufferSize);
                var header = (TransactionHeader*)_buffer;
                header->HeaderMarker = Constants.TransactionHeaderMarker;
                header->TransactionId = TransactionIdMarker;
                header->Flags = TransactionPersistenceModeFlags.JournalHeaderRecord;
                header->TxMarker = TransactionMarker.Commit;
                header->CompressedSize = -1;
                header->UncompressedSize = sizeof(Guid);
                header->TimeStampTicksUtc = DateTime.UtcNow.Ticks;

                var payload = (Guid*)(_buffer + sizeof(TransactionHeader));
                *payload = incarnation;

                header->Hash = Hashing.XXHash64.Calculate((byte*)payload, (ulong)sizeof(Guid), (ulong)header->TransactionId);

                return new Pal.journal_entry
                {
                    Base = header,
                    NumberOf4Kbs = SizeIn4Kb
                };
            }

            public void Dispose()
            {
                if (_buffer is not null)
                    PlatformSpecific.NativeMemory.Free4KbAlignedMemory(_buffer, BufferSize, _threadStats);
                _buffer = null;
            }
        }

        public ScopeForSharedJournals SharedJournalsScope()
        {
            if (_rootJournalMergedCommitsCts != null)
                throw new InvalidOperationException("Already using shared scope, can only be done once");
            _rootJournalMergedCommitsCts = new();
            return new ScopeForSharedJournals(this);
        }

        public readonly struct ScopeForSharedJournals(WriteAheadJournal journal) : IDisposable
        {
            public void Dispose()
            {
                journal?._rootJournalMergedCommitsCts?.Cancel();
                journal?.RejectCommitsToMerge();
            }
        }
        
        public WriteAheadJournal(StorageEnvironment env)
        {
            _env = env;
            _is32Bit = env.Options.ForceUsing32BitsPager || PlatformDetails.Is32Bits;
            // this must be at least 1 to ensure that we can always make forward progress
            _minimumSharedJournalsMergeCount = Math.Max(1, _env.Options.MinimumSharedJournalsMergeCount);
            _logger = RavenLogManager.Instance.GetLoggerForVoron<WriteAheadJournal>(_env.Options, env.ToString());
            _currentJournalFileSize = env.Options.InitialLogFileSize;
            _headerAccessor = env.HeaderAccessor;

            (_compressionPager, _compressionPagerState) = CreateCompressionPager(_env.Options.InitialFileSize ?? _env.Options.InitialLogFileSize);
            _journalApplicator = new WriteAheadJournal.JournalApplicator(this);
            _writePipeline = new JournalWritePipeline(_env);

            _disposeRunner = new DisposeOnce<SingleAttempt>(() =>
            {
                RejectCommitsToMerge();

                _writePipeline.Dispose();

                bool writeLockTaken = false;
                try
                {
                    _forTestingPurposes?.OnJournalDispose_BeforeTakingCompressionPagerWriteLock?.Invoke();

                    Monitor.TryEnter(_writeLock, CompressionPagerSwapWaitTime, ref writeLockTaken);

                    Volatile.Read(ref _compressionPager).Dispose();
                    ReturnCompressionMemoryReservation();
                }
                finally
                {
                    if (writeLockTaken)
                        Monitor.Exit(_writeLock);
                }

                _forTestingPurposes?.OnJournalDispose_AfterDisposingCompressionPager?.Invoke();

                _journalApplicator.Dispose();

                if (_env.Options.OwnsPagers)
                {
                    foreach (var logFile in _files)
                    {
                        logFile.Dispose();
                    }
                }

                _files = ImmutableAppendOnlyList<JournalFile>.Empty;
                _linkedJournalsRecord.Dispose();
                _journalHeaderRecord.Dispose();

                if (writeLockTaken == false)
                {
                    Volatile.Read(ref _compressionPager).Dispose();

                    if (_logger.IsWarnEnabled)
                    {
                        _logger.Warn(
                            $"Could not acquire the journal write lock within {CompressionPagerSwapWaitTime} while disposing the journal of '{_env.Options.BasePath}'. " +
                            "The compression buffer was disposed without it.");
                    }
                }
            });
        }

        public ImmutableAppendOnlyList<JournalFile> Files => _files;

        internal StorageEnvironment Env => _env;

        public WriteAheadJournal.JournalApplicator Applicator => _journalApplicator;
        
        public bool HasBranchCommits => SharedJournalState.HasBranchCommits;

        internal JournalCompressionAlgorithm ResolveJournalCompressionAlgorithm() =>
            _env.WriteFlow.ResolveJournalCompressionAlgorithm(_env.Options.JournalCompressionAlgorithm);

        public bool IsJournalWriteActive => _writePipeline.HasInFlightWrites;

        private JournalFile NextFile(long numberOf4Kbs)
        {
            var now = DateTime.UtcNow;
            
            long maxLogFileSize = _env.Options.MaxLogFileSize;

            if (now - _lastFile < JournalSizeDoublingWindow)
            {
                _currentJournalFileSize = Math.Min(maxLogFileSize, _currentJournalFileSize * 2);
            }
            var actualLogSize = _currentJournalFileSize;
            long minRequiredSize = numberOf4Kbs * 4 * Constants.Size.Kilobyte;
            if (_currentJournalFileSize < minRequiredSize)
            {
                _currentJournalFileSize = Bits.PowerOf2(minRequiredSize);
                if (_currentJournalFileSize > maxLogFileSize)
                    _currentJournalFileSize = Math.Max(maxLogFileSize, minRequiredSize);

                actualLogSize = _currentJournalFileSize;
            }

            var incarnation = Guid.NewGuid();
            var headerEntry = _journalHeaderRecord.CreateEntry(incarnation);
            if (_env.Options.Encryption.IsEnabled)
                EncryptTransaction((byte*)headerEntry.Base);

            var journalPager = _env.Options.CreateNewJournalWriter(_journalIndex + 1, minRequiredSize, actualLogSize, headerEntry, this);

            // we modify the in memory state _after_ we created the file, because we have to make sure that
            // we have created it successfully first.
            _journalIndex++;

            _lastFile = now;

            var journal = new JournalFile(journalPager, _journalIndex, FrozenSet<Guid>.Empty);
            journal.Incarnation = incarnation;
            journal.InitialWritePosIn4Kb = JournalHeaderRecord.SizeIn4Kb;
            journal.NewlyCreatedFile = true;
            journal.DoneWriting = new SingleUseFlag();
            journal.AddRef(); // one reference added by a creator - write ahead log
            journal.RegisteredEnvironments[_env] = journal;
            _files = _files.Append(journal);

            return journal;
        }

        // NextFile doubles the journal size when the previous file filled in under this time
        internal static readonly TimeSpan JournalSizeDoublingWindow = TimeSpan.FromSeconds(90);

        private void MaybePrepareNextJournal(long positionIn4Kbs)
        {
            var current = CurrentFile;
            if (current.PrewarmChecked == false && positionIn4Kbs * 2 >= current.JournalWriter.NumberOfAllocated4Kb)
            {
                current.PrewarmChecked = true;
                PrepareNextJournalInBackground(DateTime.UtcNow - _lastFile >= JournalSizeDoublingWindow / 2);
            }
        }

        private void PrepareNextJournalInBackground(bool sameSize)
        {
            var size = sameSize
                ? _currentJournalFileSize
                : Math.Min(_currentJournalFileSize * 2, _env.Options.MaxLogFileSize);

            _env.Options.PrepareRecyclableJournalInBackground(size, _env.Journal);
        }

        public bool RecoverDatabase(TransactionHeader* txHeader, Action<LogLevel, string> addToInitLog, out long lastJournalNumber, out bool skippedInvalidJournals)
        {
            // note, we don't need to do any concurrency here, happens as a single threaded
            // fashion on db startup
            var requireHeaderUpdate = false;
            skippedInvalidJournals = false;

            var currentFileHeader = _headerAccessor.CopyHeader();
            var logInfo = currentFileHeader.Journal;
            
            if (_env.Options.IncrementalBackupEnabled == false && _env.Options.CopyOnWriteMode == false)
            {
                _env.Options.DeleteJournalsBelow(logInfo.LastSyncedJournal);
            }

            var modifiedPages = new HashSet<long>();

            var journalFiles = new List<JournalFile>();
            long lastFlushedTxId = logInfo.LastSyncedTransactionId;
            long lastFlushedJournal = logInfo.LastSyncedJournal;
            long lastProcessedJournal = logInfo.LastSyncedJournal;

            // the last sync journal is allowed to be deleted, it might have been fully synced, which is fine
            // we rely on the lastSyncedTxId to verify correctness.
            var journalToStartReadingFrom = logInfo.LastSyncedJournal;
            if (_env.Options.JournalExists(journalToStartReadingFrom) == false &&
                logInfo.Flags.HasFlag(JournalInfoFlags.IgnoreMissingLastSyncJournal) ||
                journalToStartReadingFrom == -1)
                journalToStartReadingFrom++;

            var dataPager = _env.DataPager;
            var currentState = _env.CurrentStateRecord;
            var dataPagerState = currentState.DataPagerState;
            lastJournalNumber = -1;
            var deleteLastJournal = false;

            var lastJournal = _env.Options.GetLatestJournalNumber();
            lastJournal ??= journalToStartReadingFrom;

            using var allocator = new ByteStringContext(SharedMultipleUseFlag.None);

            List<long> unrecoveredJournals = null;
            
            for (var journalNumber = journalToStartReadingFrom; journalNumber <= lastJournal.Value; journalNumber++)
            {
                addToInitLog?.Invoke(LogLevel.Debug, $"Recovering journal {journalNumber:#,#;;0}...");
                var initialSize = _env.Options.InitialFileSize ?? _env.Options.InitialLogFileSize;
                var journalRecoveryName = StorageEnvironmentOptions.JournalRecoveryName(journalNumber);
                try
                {
                    (Pager journalPager, Pager.State journalPagerState) = _env.Options.OpenJournalPager(journalNumber, logInfo);
                    using var _ = journalPager;
                    (Pager recoveryPager, Pager.State recoveryPagerState) = _env.Options.CreateTemporaryBufferPager(journalRecoveryName, initialSize, _env.Options.Encryption.IsEnabled);
                    using var __ = recoveryPager;

                    RecoverCurrentJournalSize(journalPagerState, out var isMoreThanMaxFileSize);
                    if (_env.Options.JournalExists(journalNumber + 1) is false)
                        deleteLastJournal = isMoreThanMaxFileSize;

                    Pager.PagerTransactionState txState = default;
                    var transactionHeader = txHeader->TransactionId == 0 ? null : txHeader;

                    allocator.Reset();
                    
                    List<TransactionHeader> transactionHeaders;
                    var journalReader = new JournalReader(_env, journalNumber, journalPager, journalPagerState, dataPager, recoveryPager, modifiedPages, logInfo, currentFileHeader,
                        transactionHeader, allocator);
                    try
                    {
                        transactionHeaders = journalReader.RecoverAndValidate(ref dataPagerState, ref recoveryPagerState, ref txState, _env.Options);

                        if (transactionHeaders.Count > 0)
                        {
                            lastJournalNumber = journalNumber;
                            *txHeader = transactionHeaders[^1];

                            if (lastFlushedJournal != -1 && txHeader->TransactionId < lastFlushedTxId)
                            {
                                throw new InvalidOperationException(
                                    $"After recovering {journalPager.FileName} file we got tx {txHeader->TransactionId} as the last one but it's lower than last flushed transaction - tx {lastFlushedTxId} (from {StorageEnvironmentOptions.JournalName(lastFlushedJournal)})");
                            }
                            lastFlushedTxId = txHeader->TransactionId;

                            if (journalReader.Next4Kb > 0) // only if journal has some data
                            {
                                lastFlushedJournal = journalNumber;
                            }
                            else
                            {
                                // empty journal file

                                if (transactionHeaders.Count != 0)
                                    throw new InvalidOperationException($"Got empty journal file but it has some transaction headers (count: {transactionHeaders.Count})");
                            }
                        }

                    }
                    finally
                    {
                        journalReader.Complete(ref dataPagerState, ref txState);
                        journalPager.Dispose(); // need to close it before we open the journal writer
                    }

                    if (IsLinkedToRootCurrentFile(journalNumber) == false)
                    {
                        // We could have switched from non-shared to shared journals mode, or vice versa - two kinds of leftover journal can show up here:

                        // Non-shared (standalone) mode tracks all of its journals, but it can still find local journals that are
                        // hard-linked to another env's journals, left over from a previous run with shared journals enabled. We must
                        // never write to such a file - it would corrupt the env owning the other link - so hard-linked journals are
                        // kept read-only for the duration of recovery, and the env allocates a fresh journal for subsequent writes.

                        // Shared (branch) mode can still find non-hard-linked journals left over from a non-shared interlude. We never
                        // write to them, but we track them in journalFiles so the normal flush/sync path reclaims them instead of
                        // leaking them as orphans.

                        bool isHardLinked = _env.Options.IsJournalHardLinked(journalNumber);
                        var jrnlWriter = isHardLinked
                            ? _env.Options.CreateReadOnlyJournalWriter(journalNumber, journalPagerState.TotalAllocatedSize)
                            : _env.Options.CreateJournalWriter(journalNumber, journalPagerState.TotalAllocatedSize);

                        var jrnlFile = new JournalFile(jrnlWriter, journalNumber, journalReader.RecoveredJournalIds.ToFrozenSet())
                        {
                            IsHardLinked = isHardLinked,
                            Incarnation = journalReader.Incarnation
                        };
                        jrnlFile.DoneWriting = new SingleUseFlag();
                
                        if (journalReader.BypassedInvalidRegion || journalReader.UnreadableHeaderRecordDetails != null)
                        {
                            jrnlFile.DoneWriting.Raise();

                            addToInitLog?.Invoke(LogLevel.Info,
                                $"Journal '{jrnlWriter.FileName.FullPath}' has an invalid region that recovery had to bypass, it will not be used for further writes.");
                        }

                        if (isHardLinked || _env.Options.RootJournal != null)
                        {
                            // a hard link is read-only and a branch writes via the root's merger - in both cases mark the journal
                            // done-writing so it is never adopted as a writable current file

                            jrnlFile.DoneWriting.Raise();
                        }

                        jrnlFile.InitFrom(_env, journalReader, transactionHeaders);
                        jrnlFile.AddRef(); // creator reference - write ahead log

                        journalFiles.Add(jrnlFile);
                    }

                    lastProcessedJournal = journalNumber;

                    // Must run before the RequireHeaderUpdate break: a journal that ends with an incomplete transaction
                    // may still have grown the pager for its earlier valid transactions, and skipping the publish leaves
                    // DataPagerState smaller than NextPageNumber
                    _env.UpdateDataPagerState(dataPagerState);

                    addToInitLog?.Invoke(LogLevel.Debug, $"Journal {journalNumber:#,#;;0} Recovered (requireHeaderUpdate: {journalReader.RequireHeaderUpdate})");

                    var partialRecovery = journalReader.RequireHeaderUpdate;
                    if (partialRecovery || journalReader.EndedAtPipeliningHole)
                    {
                        var lastRecoveredTxId = Math.Max(txHeader->TransactionId, logInfo.LastSyncedTransactionId);
                        var laterJournals = FindLaterJournalsWithTransactionsOfOurs(journalNumber, lastJournal.Value, logInfo, currentFileHeader,
                            lastRecoveredTxId, ref dataPagerState, allocator, out var firstLaterTxId, out var firstLaterLastDurableTxId);

                        var firstMissingTxId = lastRecoveredTxId + 1;
                        if (laterJournals.Count > 0 &&
                            (firstLaterTxId == firstMissingTxId || firstLaterLastDurableTxId != -1 && firstLaterLastDurableTxId < firstMissingTxId))
                        {
                            // nothing acknowledged is missing: keep reading as usual, and the next journal's reader checks its own hole
                            partialRecovery = false;
                        }
                        else if (laterJournals.Count > 0)
                        {
                            partialRecovery = true;
                            unrecoveredJournals = laterJournals;
                            PartialRecoveryDetails =
                                $"Recovery stopped in journal {journalNumber:D19} after transaction {lastRecoveredTxId}, but journals {string.Join(", ", laterJournals.Select(n => n.ToString("D19")))} " +
                                $"hold later transactions of this environment, starting at {firstLaterTxId}. We switch to a new journal only once every write to the current one completed, " +
                                "so these transactions were acknowledged - the storage lost or damaged a completed write. The journals were not applied, and are kept with the " +
                                $"'{StorageEnvironmentOptions.UnrecoveredJournalSuffix}' suffix in '{_env.Options.JournalPath?.FullPath}' for investigation.";
                            addToInitLog?.Invoke(LogLevel.Warn, PartialRecoveryDetails);
                        }
                    }

                    if (partialRecovery) //this should prevent further load of transactions
                    {
                        PartialRecoveryDetails ??= journalReader.UnreadableHeaderRecordDetails;
                        requireHeaderUpdate = true;
                        break;
                    }
                }
                catch (InvalidJournalException)
                {
                    // the journal may have grown the data pager (and the file) for transactions applied before
                    // the error - the published state must reflect that even when we skip the journal
                    _env.UpdateDataPagerState(dataPagerState);

                    if (_env.Options.IgnoreInvalidJournalErrors == true)
                    {
                        skippedInvalidJournals = true;

                        addToInitLog?.Invoke(LogLevel.Warn,
                            $"Encountered invalid journal {journalNumber} @ {_env.Options}. Skipping this journal and keep going the recovery operation because '{nameof(_env.Options.IgnoreInvalidJournalErrors)}' options is set. " +
                            $"Any transactions applied from it before the error remain in the data file (data pager: {dataPagerState.NumberOfAllocatedPages:#,#;;0} pages)");
                        continue;
                    }

                    if (journalNumber == lastJournal.Value && logInfo.Flags.HasFlag(JournalInfoFlags.IgnoreMissingLastSyncJournal))
                    {
                        addToInitLog?.Invoke(LogLevel.Warn,
                            $"Missing journal {journalNumber} @ {_env.Options}. Skipping this journal and keep going the recovery operation because '{nameof(JournalInfoFlags.IgnoreMissingLastSyncJournal)}' flag is set");
                        continue;
                    }

                    throw;
                }
            }

            Debug.Assert(_env.CurrentStateRecord.DataPagerState.NumberOfAllocatedPages >= dataPagerState.NumberOfAllocatedPages,
                $"Published data pager state ({_env.CurrentStateRecord.DataPagerState.NumberOfAllocatedPages} pages) is behind the state recovery produced ({dataPagerState.NumberOfAllocatedPages} pages)");

            if (_env.Options.Encryption.IsEnabled == false) // for encryption, we already use AEAD, so no need
            {
                // here we want to check that the checksum on all the modified pages is valid
                // we can't do that during the journal application process because we may have modifications
                // to pages that overwrite one another. So we have to do this at the end, this will detect
                // corruption when applying journals at recovery time rather than at usage.

                if (_env.Options.SkipChecksumValidationOnDatabaseLoading == false)
                {
                    // we need to iterate from the end in order to filter out pages that was overwritten by later transaction
                    var sortedPages = modifiedPages.ToArray();

                    Array.Sort(sortedPages);

                    var overflowDetector = new RecoveryOverflowDetector();

                    addToInitLog?.Invoke(LogLevel.Debug, $"Validate checksum on {modifiedPages.Count:#,#;;0} pages");

                    var totalSp = Stopwatch.StartNew();
                    var sp = Stopwatch.StartNew();

                    for (var i = sortedPages.Length - 1; i >= 0; i--)
                    {
                        var modifiedPage = sortedPages[i];

                        if (sp.Elapsed.TotalSeconds >= 60)
                        {
                            sp.Restart();
                            addToInitLog?.Invoke(LogLevel.Debug, $"Still calculating checksum... {100.0 * (sortedPages.Length - i) / sortedPages.Length:0.00}% ({(sortedPages.Length - i):#,#;;0} out of {sortedPages.Length:#,#;;0})");
                        }

                        Pager.PagerTransactionState state = default;
                        try
                        {
                            var ptr = (PageHeader*)dataPager.AcquirePagePointerWithOverflowHandling(dataPagerState, ref state, modifiedPage);

                            int numberOfPages = Paging.Paging.GetNumberOfPages(ptr);

                            if (overflowDetector.IsOverlappingAnotherPage(modifiedPage, numberOfPages))
                            {
                                // if page is overlapping an already validated page it means this one was freed, we must not check it
                                continue;
                            }

                            _env.ValidateInMemoryPageChecksum(modifiedPage, ptr);

                            overflowDetector.SetPageChecked(modifiedPage);
                        }
                        catch (InvalidDataException e) when (PartialRecoveryDetails != null)
                        {
                            // The data file may already hold flushed changes of the transactions we did not replay. Replaying only
                            // the earlier diffs over such a page mixes two versions of it, so the checksum fails.
                            throw new InvalidDataException(
                                $"Page {modifiedPage} of {dataPager.FileName} does not match the replayed journals because recovery stopped early. {PartialRecoveryDetails} " +
                                "The data file likely already holds changes of the transactions that were not replayed. " +
                                $"Reset the index, or restore the database from a backup or another node. Original error: {e.Message}", e);
                        }
                        finally
                        {
                            state.InvokeDispose(_env, ref dataPagerState, ref state);
                        }
                    }

                    totalSp.Stop();
                    addToInitLog?.Invoke(LogLevel.Debug, $"Validate of {sortedPages.Length:#,#;;0} pages completed in {totalSp.Elapsed}");
                }
                else
                {
                    addToInitLog?.Invoke(LogLevel.Debug, $"SkipChecksumValidationOnDbLoading set to true. Skipping checksum validation of {modifiedPages.Count:#,#;;0} pages.");
                }
            }

            if (lastFlushedTxId < 0)
                VoronUnrecoverableErrorException.Raise(_env,
                    "First transaction initializing the structure of Voron database is corrupted. Cannot access internal database metadata. Create a new database to recover.");

            Debug.Assert(lastFlushedTxId >= 0);
            // Debug.Assert(lastFlushedJournal >= 0); explicitly commented - it's valid state to not flush any pages from processed journal if we had already everything synced or journal was empty
            Debug.Assert(lastProcessedJournal >= 0);

            if (journalFiles.Count > 0)
            {
                var toDelete = new List<JournalFile>();

                foreach (var journalFile in journalFiles)
                {
                    if (journalFile.Number < lastProcessedJournal)
                    {
                        _journalApplicator.AddJournalToDelete(journalFile);
                        toDelete.Add(journalFile);
                    }
                    else if (deleteLastJournal)
                    {
                        Debug.Assert(_env.Options.JournalExists(journalFile.Number) && 
                                     _env.Options.JournalExists(journalFile.Number +1) is false);
                        
                        _journalApplicator.AddJournalToDelete(journalFile);
                        toDelete.Add(journalFile);
                    }
                    else
                    {
                        journalFile.RegisteredEnvironments[_env] = journalFile;
                        _files = _files.Append(journalFile);
                    }
                }

                var instanceOfLastFlushedJournal = journalFiles.FirstOrDefault(x => x.Number == lastFlushedJournal);
                // last flushed journal might not exist because it could be already deleted and the only journal we have is empty
                if (instanceOfLastFlushedJournal != null)
                {
                    _journalApplicator.SetLastFlushed(lastFlushedTxId, instanceOfLastFlushedJournal, toDelete, null, _env.CurrentStateRecord.DataPagerState);
                }
            }

            _journalIndex = lastProcessedJournal;

            if (_files.Count > 0)
            {
                for (int i = 0; i < _files.Count-1; i++)
                {
                    _files[i].DoneWriting.Raise();
                }
                var lastFile = _files[^1];

                bool mustRollToNewFile = lastFile.DoneWriting.IsRaised();

                if (lastFile.GetAvailable4Kbs(_env.CurrentStateRecord) >= 2 && // room for next tx header + 4kb of data
                    lastFile.HasLegacyTransaction is false && // legacy txs cannot be mixed with new ones in the same file
                    mustRollToNewFile is false)
                {
                    CurrentFile = lastFile;
                }
                else
                {
                    lastFile.DoneWriting.Raise();
                    if (mustRollToNewFile)
                        addToInitLog?.Invoke(LogLevel.Info,
                            $"Journal '{lastFile.JournalWriter.FileName.FullPath}' is not fit for further writes; rolling to a new file.");
                }
            }

            addToInitLog?.Invoke(LogLevel.Debug, $"Info: Current File = '{CurrentFile?.Number}', Position (4KB)='{CurrentFile?.GetWritePosIn4KbPosition(_env.CurrentStateRecord)}'. Require Header Update = {requireHeaderUpdate}");

            if (requireHeaderUpdate)
            {
                // we didn't process all journals due to encountered errors
                // we must delete all the journals after the last processed one, and keep those that hold acknowledged transactions

                for (var journalNumber = lastProcessedJournal + 1; journalNumber <= lastJournal.Value; journalNumber++)
                {
                    if (unrecoveredJournals?.Contains(journalNumber) == true)
                        _env.Options.TryPreserveUnrecoveredJournal(journalNumber);
                    else
                        _env.Options.TryDeleteJournal(journalNumber);
                }
                
                if (CurrentFile != null)
                {
                    // we're gonna have further writes to a partially recovered journal
                    // there might be more transactions already there (even with valid hash) that we didn't apply
                    // in order to avoid false positive recovery errors next time (if the journal will still exist)
                    // let's erase not processed transactions that are gonna be overwritten anyway

                    const long fourKb = 4L * Constants.Size.Kilobyte;

                    var ptr = PlatformSpecific.NativeMemory.Allocate4KbAlignedMemory( fourKb, out var threadStats);

                    using var eraseContext = SafeJournalWriteContext.Create();
                    try
                    {
                        Memory.Set(ptr, 0, fourKb);

                        Span<Pal.journal_entry> entries = stackalloc Pal.journal_entry[1];
                        entries[0].NumberOf4Kbs = 1;
                        entries[0].Base = ptr;
                        for (long pos = CurrentFile.GetWritePosIn4KbPosition(_env.CurrentStateRecord); pos < CurrentFile.JournalWriter.NumberOfAllocated4Kb; pos++)
                        {
                            CurrentFile.JournalWriter.Write(pos, entries, 1, eraseContext);
                        }
                    }
                    finally
                    {
                        PlatformSpecific.NativeMemory.Free4KbAlignedMemory(ptr, fourKb, threadStats);
                    }
                }
            }

            if (_env.Options.CopyOnWriteMode == false)
            {
                addToInitLog?.Invoke(LogLevel.Debug, $"Cleanup Newer Invalid Journal Files (Last Flushed Journal={lastProcessedJournal})");

                CleanupNewerInvalidJournalFiles(lastProcessedJournal);
            }

            return requireHeaderUpdate;
        }

        // Recovery stopped early in journal K, after our transaction N-1: at an invalid entry at the end of K, or at a pipelining
        // hole. The various cases are:
        //
        //   K:   | ... | N-1 | <invalid> |
        //   K+1: nothing of ours                   -> the incomplete write of a crash, stop here as usual
        //
        //   K:   | ... | N-1 | <invalid> |
        //   K+1: | N | N+1 | ...                   -> our sequence continues (written after an earlier recovery stopped at the
        //                                             same point, or the invalid entry was not ours), keep reading
        //
        //   K:   | ... | N-1 | <invalid> |
        //   K+1: | <invalid: N> | N+1 (W=N-1) |    -> N+1 was submitted while N was in flight: a pipelining hole in K+1 (two
        //                                             crashes in a row), keep reading - the reader of K+1 checks that hole
        //
        //   K:   | ... | N-1 | <invalid: N> |
        //   K+1: | N+1 | N+2 | ...                 -> K+1 was written after every write to K completed, so N was acknowledged
        //                                             and is lost: partial recovery, and K+1 is kept for investigation
        //
        // Returns the journals after stoppedAtJournal that hold a transaction of ours above lastRecoveredTxId (N-1), and the
        // id and the durability watermark (W, -1 when not recorded) of the first such transaction.
        private List<long> FindLaterJournalsWithTransactionsOfOurs(long stoppedAtJournal, long lastJournal, JournalInfo logInfo, FileHeader currentFileHeader,
            long lastRecoveredTxId, ref Pager.State dataPagerState, ByteStringContext allocator, out long firstTransactionId, out long firstLastDurableTxIdAtSubmit)
        {
            var journals = new List<long>();
            firstTransactionId = -1;
            firstLastDurableTxIdAtSubmit = -1;

            for (var journalNumber = stoppedAtJournal + 1; journalNumber <= lastJournal; journalNumber++)
            {
                if (_env.Options.JournalExists(journalNumber) == false)
                    continue;

                (Pager journalPager, Pager.State journalPagerState) = _env.Options.OpenJournalPager(journalNumber, logInfo);
                using var _ = journalPager;

                Pager.PagerTransactionState txState = default;
                var journalReader = new JournalReader(_env, journalNumber, journalPager, journalPagerState, _env.DataPager, recoveryPager: null, [], logInfo, currentFileHeader,
                    previous: null, allocator);
                (long TransactionId, long LastDurableTxIdAtSubmit)? found;
                try
                {
                    found = journalReader.FindTransactionOfOursAbove(_env.Options, ref txState, lastRecoveredTxId);
                }
                finally
                {
                    journalReader.Complete(ref dataPagerState, ref txState);
                }

                if (found == null)
                    continue;

                if (journals.Count == 0)
                    (firstTransactionId, firstLastDurableTxIdAtSubmit) = found.Value;

                journals.Add(journalNumber);
            }

            return journals;
        }

        // the root's current file is adopted by EnsureRegistered - a done-writing entry for it would delete the link under the root's writer
        private bool IsLinkedToRootCurrentFile(long journalNumber)
        {
            string rootCurrentPath = _env.Options.RootJournal?.CurrentFile?.JournalWriter?.FileName.FullPath;
            if (rootCurrentPath == null)
                return false;

            return _env.Options.IsLinked(journalNumber, rootCurrentPath, out _);
        }

        // Set when recovery stopped early while later journals hold acknowledged transactions of ours
        internal string PartialRecoveryDetails { get; private set; }

        private void CleanupNewerInvalidJournalFiles(long lastSyncedJournal)
        {
            // we want to check that we cleanup newer log files, since everything from
            // the current file is considered corrupted
            var badJournalFiles = lastSyncedJournal;
            while (true)
            {
                badJournalFiles++;
                if (_env.Options.TryDeleteJournal(badJournalFiles) == false)
                {
                    break;
                }
            }
        }

        private void RecoverCurrentJournalSize(Pager.State state, out bool isMoreThanMaxFileSize)
        {
            var journalSize = Bits.PowerOf2(state.TotalAllocatedSize);
            if (journalSize >= _env.Options.MaxLogFileSize) // can't set for more than the max log file size
            {
                isMoreThanMaxFileSize = true;
                return;
            }

            // this set the size of the _next_ journal file size
            _currentJournalFileSize = Math.Min(journalSize, _env.Options.MaxLogFileSize);
            isMoreThanMaxFileSize = false;
        }

        public void Dispose()
        {
            _disposeRunner.Dispose();
        }

        public JournalInfo GetCurrentJournalInfo()
        {
            return _headerAccessor.Get((in FileHeader header) => header.Journal);
        }

        public sealed class JournalApplicator : IDisposable
        {
            private readonly ConcurrentDictionary<long, JournalFile> _journalsToDelete = new();
            private readonly object _flushingLock = new();
            private readonly SemaphoreSlim _fsyncLock = new(1);
            private readonly WriteAheadJournal _waj;
            private readonly ManualResetEventSlim _flusherShouldRecheckJournalState = new();
            private readonly LockTaskResponsible _flushLockTaskResponsible;

            public int FlushInProgress;

            public sealed record LastFlushState(long TransactionId, 
                JournalFile Journal, 
                List<JournalFile> JournalsToDelete,
                List<(string Path, long Journal)> PathsToSync,
                TreeRootHeader Root,
                long LastPageNumber,
                Pager.State DataPagerState)
            {
                public readonly SingleUseFlag DoneFlag = new();

                public long JournalId => Journal?.Number ?? -1;
                public bool IsValid => Journal != null && JournalsToDelete != null;

                public static LastFlushState Empty => new(-1, null, null, null, default, -1, null);
            }

            private LastFlushState _lastFlushed = LastFlushState.Empty;
            // touched only under _flushingLock
            private readonly List<(long Start, long Count)> _pendingSparseRegions = new();

            // mirrors _pendingSparseRegions.Count so the idle timer can tell there is something to punch
            // without taking the flushing lock
            private int _pendingSparseRegionsCount;

            // touched only under _flushingLock
            private FlushBuffers _flushBuffers;

            private struct FlushBuffers
            {
                private const int MinSize = 1024;
                private const int ShrinkAfterUnderusedStreakOf = 16;

                public Pal.page_to_write[] Pages;
                public long[] Candidates;
                public int[] Order;
                private int _underusedStreak;

                public void EnsureCapacity(int required)
                {
                    if (Pages == null || required > Pages.Length)
                    {
                        var size = required > 1 << 30 ? required : Math.Max(MinSize, Bits.PowerOf2(required));
                        Allocate(size);
                        return;
                    }

                    if (Pages.Length > MinSize && required < Pages.Length / 2)
                    {
                        if (++_underusedStreak >= ShrinkAfterUnderusedStreakOf)
                            Allocate(Math.Max(MinSize, Pages.Length / 2));
                        return;
                    }

                    _underusedStreak = 0;
                }

                private void Allocate(int size)
                {
                    Pages = GC.AllocateUninitializedArray<Pal.page_to_write>(size);
                    Candidates = GC.AllocateUninitializedArray<long>(size);
                    Order = GC.AllocateUninitializedArray<int>(size);
                    _underusedStreak = 0;
                }
            }
            private long _totalWrittenButUnsyncedBytes;
            private readonly BloomFilter _unsyncedPages; // bloom filter of the data file pages flushed since the last sync started, under _flushingLock
            private bool _ignoreLockAlreadyTaken;
            private Func<LowLevelTransaction, bool> _updateJournalStateAfterFlush;
            private bool _updateJournalStateApplied;// only ever touched under the write tx lock
            private DateTime _lastFlushTime;
            private DateTime _lastSyncTime;

            public bool HasUpdateJournalStateAfterFlush => _updateJournalStateAfterFlush != null;

            public void AddJournalToDelete(JournalFile journal)
            {
                _journalsToDelete[journal.Number] = journal;
            }

            public void OnTransactionCommitted(LowLevelTransaction tx)
            {
                var action = _updateJournalStateAfterFlush;
                if (action == null)
                    return;
                if (action.Invoke(tx)) // ensures that we know which transaction completed the flush
                    tx.AppliedJournalStateAction = action;
            }

            public void OnTransactionCompleted(LowLevelTransaction tx)
            {
                // we are getting the transaction here just to verify that the write lock is held
                Debug.Assert(tx.Flags is TransactionFlags.ReadWrite);
                if (tx.AppliedJournalStateAction == null ||
                    // we may get a _previous_ transaction that _also_ applied a flush, but not the most recent one...
                    ReferenceEquals(tx.AppliedJournalStateAction, _updateJournalStateAfterFlush) == false)
                    return;

                if (tx.Committed)
                {
                    _updateJournalStateAfterFlush = null;
                    _flusherShouldRecheckJournalState.Set();
                }
                else
                {
                    // the carrier applied the cycle's update but failed to commit: must run again on the next tx
                    // safe to run again. Freed scratch entries were zeroed, and the journal pruning re-resolves
                    _updateJournalStateApplied = false;
                }
            }

            public void AfterTransactionWriteLockReleased()
            {
                _flusherShouldRecheckJournalState.Set();
            }

            public long LastFlushedTransactionId => _lastFlushed.TransactionId;
            public long LastFlushedJournalId => _lastFlushed.JournalId;
            public long TotalWrittenButUnsyncedBytes => Interlocked.Read(ref _totalWrittenButUnsyncedBytes);

            internal int TotalCommittedSinceLastFlushPages;
            internal bool ShouldFlush => TotalCommittedSinceLastFlushPages != 0 || _lastFlushed.TransactionId != _waj._env.CurrentReadTransactionId;

            public bool ShouldSync => TotalWrittenButUnsyncedBytes != 0;
            public int JournalsToDeleteCount => _journalsToDelete.Count;
            public JournalFile[] JournalsToDelete => _journalsToDelete.Values.ToArray();

            public DateTime LastFlushTime => _lastFlushTime;
            public DateTime LastSyncTime => _lastSyncTime;


            public JournalApplicator(WriteAheadJournal waj)
            {
                _waj = waj;
                _unsyncedPages = new BloomFilter(64 * Constants.Size.Kilobyte);
                _flushLockTaskResponsible = new LockTaskResponsible(_flushingLock, waj._env.Token)
                {
#if DEBUG
                    OnBeforeLockEnter = () => ThrowOnFlushLockEnterWhileWriteTransactionLockIsTaken()
#endif
                };
            }

            private ApplyLogsToDataFileState _applyLogsToDataFileStateFromPreviousFailedAttempt;

            private bool _failedToUpdateJournalState = false;

            public void ApplyLogsToDataFile(CancellationToken token, TimeSpan timeToWait)
            {
                if (token.IsCancellationRequested)
                    return;

                if (Monitor.IsEntered(_flushingLock) && _ignoreLockAlreadyTaken == false)
                    throw new InvalidJournalFlushRequestException("Applying journals to the data file has been already requested on the same thread");

                ApplyLogsToDataFileState currentState = null;
                ByteStringContext byteStringContext = null;
                bool lockTaken = false;
                try
                {
                    ThrowOnFlushLockEnterWhileWriteTransactionLockIsTaken();

                    Monitor.TryEnter(_flushingLock, timeToWait, ref lockTaken);

                    if (lockTaken == false)
                    {
                        if (timeToWait == TimeSpan.Zero)
                            // someone else is flushing, and we were explicitly told that we don't care about this
                            // so there is no point in throwing
                            return;

                        throw new TimeoutException(
                            $"Could not acquire the write lock in {timeToWait.TotalSeconds} seconds");
                    }

                    Interlocked.Exchange(ref FlushInProgress, 1);

                    if (_waj._env.Disposed)
                        return;

                    if (_failedToUpdateJournalState)
                    {
                        // we have failed to update the journal state during the last flush, the environment is considered to be in faulty state (hence it's going to be restarted)
                        // we need to refrain from executing more flushes since we cannot relay neither on in-memory nor data date of the environment

                        if (_waj._logger.IsWarnEnabled)
                        {
                            _waj._logger.Warn("Ignoring the flush due to failure in updating the journal state. This is a catastrophic failure so the environment is going to be restarted.");
                        }
                        return;
                    }

                    _forTestingPurposes?.OnApplyLogsToDataFileUnderFlushingLock?.Invoke();
                    _waj._env.ActiveTransactions.ForceRecheckingOldestTransactionByFlusherThread();
                    long uptoTxIdExclusive = _waj._env.ActiveTransactions.OldestTransaction;

                    if (_applyLogsToDataFileStateFromPreviousFailedAttempt != null)
                    {
                        // we have to keep this around since TryGetLatestEnvironmentStateToFlush will _consume_ the state
                        // so until we successfully flush the data, we need to remember to repeat this operation
                        // flushing can fail because of disk full, etc...
                    }
                    else
                    {
                        // RavenDB-13302: we need to force a re-check this before we make decisions here
                        _applyLogsToDataFileStateFromPreviousFailedAttempt = _waj._env.TryGetLatestEnvironmentStateToFlush(
                            uptoTxIdExclusive: uptoTxIdExclusive);
                        if (_applyLogsToDataFileStateFromPreviousFailedAttempt == null)
                            return; // nothing to do
                    }

                    _forTestingPurposes?.OnApplyLogsToDataFile_BeforeWritingToDataFile?.Invoke();


                    Debug.Assert(_applyLogsToDataFileStateFromPreviousFailedAttempt is { Record: not null, Buffers: not null });
                    var currentTotalCommittedSinceLastFlushPages = TotalCommittedSinceLastFlushPages;

                    Pager.State dataPagerState;

                    // the flushed page ranges are needed only when there are sparse regions to subtract them from
                    List<(long Start, long Count, long AllocatedInTransaction)> flushedPageRanges = null;
                    if (_applyLogsToDataFileStateFromPreviousFailedAttempt.SparseRegions is { Count: > 0 } || _pendingSparseRegions.Count > 0)
                        flushedPageRanges = new List<(long Start, long Count, long AllocatedInTransaction)>();

                    try
                    {
                        byteStringContext = new ByteStringContext(SharedMultipleUseFlag.None);
                        dataPagerState = ApplyPagesToDataFileFromScratch(_applyLogsToDataFileStateFromPreviousFailedAttempt, flushedPageRanges);
                    }
                    catch (Exception e) when (e is OutOfMemoryException or EarlyOutOfMemoryException)
                    {
                        if (_waj._logger.IsWarnEnabled)
                        {
                            _waj._logger.Warn("Could not allocate enough space to apply pages to data file", e);
                        }
                        // on 32 bits systems, we likely run out of address space, nothing that we can do, this should
                        // be handled by the 32 bits pager.
                        return;
                    }
                    catch (DiskFullException diskFullEx)
                    {
                        if (_waj._logger.IsErrorEnabled)
                        {
                            _waj._logger.Error("The disk is full!", diskFullEx);
                        }
                        _waj._env.HandleDataDiskFullException(diskFullEx);

                        if (_waj._env.Options.ManualFlushing)
                            throw;

                        return;
                    }

                    // we can clear this here, since we aren't handling any errors further down this function
                    // any error from here on out is a catastrophic failure, and will be handled by recovering from 
                    // scratch
                    currentState = _applyLogsToDataFileStateFromPreviousFailedAttempt;
                    _applyLogsToDataFileStateFromPreviousFailedAttempt = null;

                    Interlocked.Add(ref TotalCommittedSinceLastFlushPages, -currentTotalCommittedSinceLastFlushPages);

                    // update pending _before_ ApplyJournalStateAfterFlush: that method can re-enter on this thread and run a queued sync's
                    // punch (WaitForJournalStateToBeUpdated -> RunTaskIfNotAlreadyRan), so pending must already include this flush's frees
                    // and exclude the pages a later transaction reallocated
                    if (flushedPageRanges != null)
                    {
                        // pending frees predate every page written here
                        SubtractRanges(_pendingSparseRegions, flushedPageRanges, freedInTransaction: _lastFlushed.TransactionId);
                    }

                    if (currentState.SparseRegions != null)
                    {
                        foreach ((long freedInTransaction, List<(long Start, long Count)> regions) in currentState.SparseRegions)
                        {
                            if (flushedPageRanges != null)
                                SubtractRanges(regions, flushedPageRanges, freedInTransaction);

                            _pendingSparseRegions.AddRange(regions);
                        }

                        StorageEnvironment.MergeSparseRegions(_pendingSparseRegions);
                    }

                    Volatile.Write(ref _pendingSparseRegionsCount, _pendingSparseRegions.Count);

                    try
                    {
                        ApplyJournalStateAfterFlush(token, currentState.Buffers, currentState.Record, dataPagerState, byteStringContext);
                    }
                    catch (Exception)
                    {
                        _failedToUpdateJournalState = true;
                        throw;
                    }

                    _waj._env.SuggestSyncDataFile();
                }
                finally
                {
                    if (_applyLogsToDataFileStateFromPreviousFailedAttempt == null) // cannot clear this if we are going to re-use it next time 
                    {
                        currentState?.Buffers.Clear();
                    }
                    byteStringContext?.Dispose();
                    if (lockTaken)
                    {
                        Interlocked.Exchange(ref FlushInProgress, 0);
                        Monitor.Exit(_flushingLock);
                    }
                }

                _waj._env.LogsApplied();
            }

            private void ApplyJournalStateAfterFlush(CancellationToken token,
                List<PageFromScratchBuffer> bufferOfPageFromScratchBuffersToFree,
                EnvironmentStateRecord record,
                Pager.State dataPagerState,
                ByteStringContext byteStringContext)
            {
                _forTestingPurposes?.OnApplyJournalStateAfterFlush?.Invoke();

                // the idea here is that even though we need to run the journal through its state update under the transaction lock
                // we don't actually have to do that in our own transaction, what we'll do is to setup things so if there is a running
                // write transaction, we'll piggy back on its commit to complete our process, without interrupting its work
                var transactionPersistentContext = new TransactionPersistentContext(true);
                _flusherShouldRecheckJournalState.Reset();
                ExceptionDispatchInfo edi = null;
                var sp = Stopwatch.StartNew();

                _updateJournalStateApplied = false;

                var applied = WaitForJournalStateToBeUpdated(token, transactionPersistentContext, txw =>
                {
                    if (_updateJournalStateApplied) // no concurrency, the tx write lock ensures this
                        return false; // a previous transaction in the async chain already applied this cycle

                    try
                    {
                        txw.UpdateDataPagerState(dataPagerState);
                        UpdateJournalStateUnderWriteTransactionLock(txw, bufferOfPageFromScratchBuffersToFree, record);

                        _updateJournalStateApplied = true;

                        if (_waj._logger.IsDebugEnabled)
                            _waj._logger.Debug($"Updated journal state under write tx lock (txId: {txw.Id}) after waiting for {sp.Elapsed}");

                        return true;
                    }
                    catch (Exception e)
                    {
                        if (_waj._logger.IsWarnEnabled)
                            _waj._logger.Warn($"Failed to update journal state under write tx lock (waited - {sp.Elapsed})", e);

                        edi = ExceptionDispatchInfo.Capture(e);
                        throw;
                    }
                }, byteStringContext);

                if (edi != null)
                    edi.Throw();
                else if (applied && _updateJournalStateApplied == false)
                    throw new InvalidOperationException($"Journal state was not applied successfully after the flush (waited - {sp.Elapsed}, last flushed tx: id - {record.TransactionId}, written to journal - {record.FlushedToJournal})");
            }


            private bool WaitForJournalStateToBeUpdated(CancellationToken token, TransactionPersistentContext transactionPersistentContext,
                Func<LowLevelTransaction, bool> currentAction, ByteStringContext byteStringContext)
            {
                _forTestingPurposes?.OnWaitForJournalStateToBeUpdated_BeforeAssigning_updateJournalStateAfterFlush?.Invoke();

                Interlocked.Exchange(ref _updateJournalStateAfterFlush, currentAction);

                _forTestingPurposes?.OnWaitForJournalStateToBeUpdated_AfterAssigning_updateJournalStateAfterFlush?.Invoke();

                do
                {
                    LowLevelTransaction txw = null;
                    try
                    {
                        try
                        {
                            txw = _waj._env.NewLowLevelTransaction(transactionPersistentContext,
                                TransactionFlags.ReadWrite, timeout: TimeSpan.Zero, context: byteStringContext);
                        }
                        catch (OperationCanceledException)
                        {
                            return false; // we disposed the server
                        }
                        catch (TimeoutException)
                        {
                            // couldn't get the transaction lock, we'll wait for the running transaction to complete
                            // for a bit, and then try again

                            _flushLockTaskResponsible.RunTaskIfNotAlreadyRan();

                            // 2 options here:
                            // - we got a notification after the transaction was committed, in which case 
                            //   _updateJournalStateAfterFlush was set to null while it was holding the write tx lock
                            //   and we'll exit (from the while)
                            // - we got a notification that the transaction is over (for any reason)
                            //   and we'll try to acquire the write tx lock again

                            var satisfiedIndex = WaitHandle.WaitAny([_flusherShouldRecheckJournalState.WaitHandle, token.WaitHandle], TimeSpan.FromMilliseconds(250));

                            switch (satisfiedIndex)
                            {
                                case 0:
                                    // this is just a precaution in order to prevent a loop here if the implementation will change in the future.
                                    _flusherShouldRecheckJournalState.Reset();
                                    continue;

                                case 1:
                                    // cancellation token
                                    return false;

                                case WaitHandle.WaitTimeout:
                                    // timeout
                                    continue;

                                default:
                                    throw new InvalidOperationException($"Unknown handle at index: {satisfiedIndex}");
                            }
                        }

                        // here we rely on the Commit() invoking the _updateJournalStateAfterFlush call as part of its work
                        txw.Commit();
                    }
                    finally
                    {
                        txw?.Dispose();
                    }
                    // if it was changed, this means that we are done - note that it could be applied by the commit of another write transaction
                } while (currentAction == _updateJournalStateAfterFlush);

                return true;
            }

            private void UpdateJournalStateUnderWriteTransactionLock(LowLevelTransaction txw,
                List<PageFromScratchBuffer> bufferOfPageFromScratchBuffersToFree,
                EnvironmentStateRecord flushedRecord)
            {
                _forTestingPurposes?.OnUpdateJournalStateUnderWriteTransactionLock?.Invoke();

                JournalFile journalFile = _waj._files.FirstOrDefault(x => x.Number == flushedRecord.FlushedToJournal);
                if (journalFile is null &&
                    // a rerun after a tx rollback: previously pruned the flushed journal
                    _journalsToDelete.TryGetValue(flushedRecord.FlushedToJournal, out journalFile) == false)
                {
                    throw new InvalidOperationException($"Unable to find journal file {flushedRecord.FlushedToJournal} in {_waj._env.DataPager.FileName}");
                }

                var unusedJournals = new List<JournalFile>();
                if (_waj._env.HasAdditionalTransactionsToFlush)
                {
                    _waj._files = _waj._files.RemoveWhile(x =>
                    {
                        if (x.Number < flushedRecord.FlushedToJournal)
                            return true;
                        return x.Number == flushedRecord.FlushedToJournal && x.GetAvailable4Kbs(flushedRecord) == 0;
                    }, unusedJournals);
                }
                else
                {
                    // this means that there are no additional transactions to flush, 
                    // and since we are under the write lock, there are no new transactions 
                    // created, so we can skip the latest journal state, since it may have
                    // been updated using a branch env without creating a real transaction
                    // on the root, or the root may have completed writing to the journal
                    // without updating the branch. So we rely on the done writing flag
                    // to tell us that the file is no longer meant for writing and since
                    // there are no pending transactions to flush, we can safely delete
                    // all journals that are done writing
                    _waj._files = _waj._files.RemoveWhile(x => x.DoneWriting.IsRaised(), unusedJournals);
                }

                if (_waj._logger.IsDebugEnabled)
                {
                    _waj._logger.Debug($"Detected {unusedJournals.Count} unused journals after flush ({nameof(flushedRecord.TransactionId)} - {flushedRecord.TransactionId}). " +
                                          $"Journals to delete: {string.Join(',', unusedJournals.Select(x => x.Number.ToString()))}");
                }

                foreach (var unused in unusedJournals)
                {
                    AddJournalToDelete(unused);
                }

                List<(string Path, long Journal)> pathsToSync = null;
                var journalsToDelete = _journalsToDelete.Values.ToList();
                if (journalsToDelete.Count > 0)
                {
                    pathsToSync = _waj._linkedJournalsRecord.GetFoldersToSync(journalsToDelete.Max(x => x.Number));
                }

                SetLastFlushed(flushedRecord.TransactionId, journalFile, journalsToDelete, pathsToSync, txw.DataPagerState);

                if (_waj._files.Count == 0)
                {
                    _waj.CurrentFileIsDone();
                }

                var scratchBufferPool = _waj._env.ScratchBufferPool;
                if (scratchBufferPool == null)
                    throw new ArgumentNullException(nameof(scratchBufferPool));
                if (bufferOfPageFromScratchBuffersToFree == null)
                    throw new ArgumentNullException(nameof(bufferOfPageFromScratchBuffersToFree));
#if DEBUG
                var freedUpToTx = long.MinValue;
                var minScratchNumber = int.MaxValue;
                var maxScratchNumber = int.MinValue;
#endif
                var bufferedToFree = CollectionsMarshal.AsSpan(bufferOfPageFromScratchBuffersToFree);
                for (var i = 0; i < bufferedToFree.Length; i++)
                {
                    ref var pageFromScratchBuffer = ref bufferedToFree[i];
                    if (pageFromScratchBuffer.File == null)
                        continue;

                    scratchBufferPool.Free(txw, pageFromScratchBuffer);

#if DEBUG
                    freedUpToTx = long.Max(freedUpToTx, pageFromScratchBuffer.AllocatedInTransaction);
                    maxScratchNumber = int.Max(maxScratchNumber, pageFromScratchBuffer.File.Number);
                    minScratchNumber = int.Min(minScratchNumber, pageFromScratchBuffer.File.Number);
#endif
                    pageFromScratchBuffer = default;
                }

#if DEBUG
                for (int i = minScratchNumber; i <= maxScratchNumber; i++)
                {
                    var scratchBufferFile = scratchBufferPool.GetScratchBufferFile(i);

                    if (scratchBufferFile == null)
                        continue;

                    scratchBufferFile.AssertNoPagesAllocatedInTransactionOlderThan(freedUpToTx);
                }
#endif
            }

            private const int DefaultWritebackPipelineDepth = 4;

            private static readonly int? PinnedWritebackDepth =
                int.TryParse(Environment.GetEnvironmentVariable("VORON_WRITEBACK_DEPTH"), out var pinned) && pinned >= 1
                    ? pinned : null;

            private bool _writebackNotSupported;

            /// <summary>
            /// Push data to the drive, in a paced manner, so if we have 1GB to write, we won't push that all at once. 
            /// We send it in blocks, and that avoids saturating the I/O channels, so journal writes aren't "stuck in a traffic jam".
            /// </summary>
            private Pal.WritebackStats WritebackDirtyRanges(Pager.State dataPagerState)
            {
                var options = _waj._env.Options;
                if (_writebackNotSupported)
                    return default;

                var dataPager = _waj._env.DataPager;
                var depth = PinnedWritebackDepth ?? DefaultWritebackPipelineDepth;

                var rc = Pal.rvn_pager_writeback_dirty(dataPagerState.Handle, depth,
                    options.SyncWritebackBlockSizeInMb * Constants.Size.Megabyte,
                    options.SyncWritebackMinContiguousSizeInKb * Constants.Size.Kilobyte, out var stats, out var error);

                if (rc == PalFlags.FailCodes.FailWritebackNotSupported)
                {
                    _writebackNotSupported = true;
                    return default;
                }

                if (rc != PalFlags.FailCodes.Success)
                    PalHelper.ThrowLastError(rc, error, $"Failed to writeback dirty ranges of {dataPager.FileName}");

                if (_waj._logger.IsDebugEnabled && stats.BytesWritten > 0)
                {
                    _waj._logger.Debug(
                        $"Writeback of {stats.BytesWritten / Constants.Size.Kilobyte:#,#0} kb in {stats.RangesWritten:#,#} ranges " +
                        $"(depth {depth}, waited {TimeSpan.FromTicks(stats.TotalWaitTicks).TotalMilliseconds:#,#0} ms, max range {TimeSpan.FromTicks(stats.MaxRangeWaitTicks).TotalMilliseconds:#,#0} ms, " +
                        $"{stats.BytesSkipped / Constants.Size.Kilobyte:#,#0} kb in sparse runs left to the kernel, " +
                        $"{stats.SetBitsRemaining:#,#0} dirty pages remain) for {dataPager.FileName}");
                }

                return stats;
            }

            /// <summary>
            /// After each flush, initiate-only writeback of the freshly accumulated dirty ranges to the drive.
            /// This trickle the writes to the disk on a roughly constant basis, so we don't have a huge writeback at the end of 
            /// a long flush, which would stall journal writes. Under load, this will be deferred to the explict sync to avoid 
            /// slowing down journal writes.
            /// </summary>
            private void TrickleWriteback(Pager dataPager, Pager.State dataPagerState)
            {
                var options = _waj._env.Options;
                if (_writebackNotSupported || options.SyncWritebackBlockSizeInMb <= 0)
                    return;

                if (PlatformDetails.RunningOnPosix == false)
                    return; // FlushViewOfFile has no initiate-only form - it would stall the flush

                if (options.RootJournal != null)
                    return; // non-root (shared-journal) environments never trickle

                var gate = options.DeviceWriteBudget;
                if (gate != null && gate.ShouldDrain())
                    return; // drain mode - the sync owns the writeback now

                var rc = Pal.rvn_pager_writeback_dirty(dataPagerState.Handle, pipelineDepth: 0 /* initiate only */,
                    options.SyncWritebackBlockSizeInMb * Constants.Size.Megabyte,
                    options.SyncWritebackMinContiguousSizeInKb * Constants.Size.Kilobyte, out var stats, out var error);

                if (rc == PalFlags.FailCodes.FailWritebackNotSupported)
                {
                    _writebackNotSupported = true;
                    return;
                }

                if (rc != PalFlags.FailCodes.Success)
                    PalHelper.ThrowLastError(rc, error, $"Failed to trickle writeback of {dataPager.FileName}");

                if (_waj._logger.IsDebugEnabled && (stats.BytesWritten > 0 || stats.BytesSkipped > 0))
                {
                    _waj._logger.Debug(
                        $"Trickle writeback initiated {stats.BytesWritten / Constants.Size.Kilobyte:#,#0} kb in {stats.RangesWritten:#,#} ranges " +
                        $"({stats.BytesSkipped / Constants.Size.Kilobyte:#,#0} kb in sparse runs kept for merging, " +
                        $"{stats.PagesDeferredHot:#,#0} hot pages deferred, " +
                        $"{stats.SetBitsRemaining:#,#0} dirty pages remain) for {dataPager.FileName}");
                }
            }

            public void WaitForSyncToCompleteOnDispose()
            {
                if (Monitor.IsEntered(_flushingLock) == false)
                    throw new InvalidOperationException("This method can only be called while holding the flush lock");

                if (_waj._env.Disposed == false)
                    throw new InvalidOperationException(
                        "This method can only be called after the storage environment has been disposed");

                if (_fsyncLock.Wait(0))
                {
                    _fsyncLock.Release();
                    return;
                }

                // now the sync lock is in progress, but it can't complete because we are holding the flush lock
                // we'll first give the flush lock and then wait on the FSync lock until the sync is completed
                // then we'll re-aqcuire the flush lock

                Monitor.Exit(_flushingLock);
                try
                {
                    // we wait to take the lock here to ensure that all previous sync operations
                    // has completed, and we know that no new ones can start
                    using (DisposeAudit.Step("wait for the data file sync"))
                        _fsyncLock.Wait();
                    try
                    {
                        // now we know that the sync is done
                        // we also know that no other sync can start now
                        // because Disposed is set to true
                    }
                    finally
                    {
                        _fsyncLock.Release();
                    }
                }
                finally
                {
                    ThrowOnFlushLockEnterWhileWriteTransactionLockIsTaken();

                    using (DisposeAudit.Step("take the flushing lock back"))
                        Monitor.Enter(_flushingLock);// reacquire the lock
                }
            }

            private TestingStuff _forTestingPurposes;

            internal TestingStuff ForTestingPurposesOnly()
            {
                if (_forTestingPurposes != null)
                    return _forTestingPurposes;

                return _forTestingPurposes = new TestingStuff();
            }

            internal sealed class TestingStuff
            {
                internal Action OnUpdateJournalStateUnderWriteTransactionLock;

                internal Action OnApplyLogsToDataFileUnderFlushingLock;

                internal Action OnApplyLogsToDataFile_BeforeWritingToDataFile;

                internal Action OnWaitForJournalStateToBeUpdated_BeforeAssigning_updateJournalStateAfterFlush;

                internal Action OnWaitForJournalStateToBeUpdated_AfterAssigning_updateJournalStateAfterFlush;

                internal Action OnApplyJournalStateAfterFlush;
            }

            // This can take a LONG time, and it needs to run concurrently with the
            // rest of the system, so in order to handle this properly, we do:
            // 1) Take the flushing lock (if we fail, we'll requeue for the sync)
            // 2) Take a snapshot of the current status of this env flushing status
            // 3) Release the lock & sync the file (take a long time)
            // 4) Re-take the lock, update the sync status in the header with the values we snapshotted
            public sealed class SyncOperation(WriteAheadJournal.JournalApplicator parent, IoMetrics.SyncReason reason = IoMetrics.SyncReason.Explicit) : IDisposable
            {
                bool _fsyncLockTaken;
                private LastFlushState _lastFlushed;
                long _currentTotalWrittenBytes = -1;
                private readonly TaskCompletionSource<object> _tcs = new(TaskCreationOptions.RunContinuationsAsynchronously);

                public Task Task => _tcs.Task;

                internal Action AfterGatherInformationAction;

                public bool SyncDataFile()
                {
                    _fsyncLockTaken = parent._fsyncLock.Wait(0);
                    if (_fsyncLockTaken == false)
                    {
                        // probably another sync taking place right now, let us schedule another one, just in case
                        parent._waj._env.SuggestSyncDataFile();
                        return false;
                    }

                    if (parent._flushLockTaskResponsible.WaitForTaskToBeDone(GatherInformationToStartSync) == false)
                        return false;

                    AfterGatherInformationAction?.Invoke();

                    if (parent._waj._env.Disposed)
                        return false;

                    CallPagerSync();
                    
                    if (_lastFlushed.PathsToSync is not null)
                    {
                        var record = parent._waj._env.CurrentStateRecord;
                        string[] paths = _lastFlushed.PathsToSync.Select(x => x.Path).ToArray();
                        var rc = Pal.rvn_sync_directories(record.DataPagerState.Handle, paths, paths.Length, out var err);
                        if(rc != PalFlags.FailCodes.Success)
                            PalHelper.ThrowLastError(rc, err, $"Failed to sync directories during flush: {string.Join(",", paths)}");
                    }

                    // can take a long time, need to check again
                    if (parent._waj._env.Disposed)
                        return false;

                    return parent._flushLockTaskResponsible.WaitForTaskToBeDone(UpdateDatabaseStateAfterSync);
                }

                private bool UpdateDatabaseStateAfterSync()
                {
                    AssertGatherInformationToStartSyncBeforeUpdate();

                    if (parent._waj._env.Disposed)
                        return false;

                    // runs here because the file is now synced (clean) and we hold _flushingLock - the deferred punch's two preconditions (RavenDB-26910)
                    parent.ApplyPendingSparseRegions(onIdle: false);

                    Interlocked.Add(ref parent._totalWrittenButUnsyncedBytes, -_currentTotalWrittenBytes);

                    var ignoreLastSyncJournalMissing = false;
                    foreach (var item in _lastFlushed.JournalsToDelete)
                    {
                        if (item.Number == _lastFlushed.JournalId)
                        {
                            // we are about to delete it, so safe to ignore this
                            ignoreLastSyncJournalMissing = true;
                            break;
                        }
                    }

                    parent.UpdateFileHeaderAfterDataFileSync(_lastFlushed, ignoreLastSyncJournalMissing);

                    if (_lastFlushed.PathsToSync is not null)
                        parent._waj._linkedJournalsRecord.MarkFoldersSynced(_lastFlushed.PathsToSync);

                    foreach (var toDelete in _lastFlushed.JournalsToDelete)
                    {
                        if (toDelete.Number > _lastFlushed.JournalId) // precaution
                            continue;
                        
                        if (parent._waj._env.Options.IncrementalBackupEnabled == false)
                            toDelete.ShouldDelete = true;

                        parent._journalsToDelete.TryRemove(toDelete.Number, out _);
                        toDelete.Release();
                    }

                    parent._lastSyncTime = DateTime.UtcNow;

                    return true;
                }

                [Conditional("DEBUG")]
                private void AssertGatherInformationToStartSyncBeforeUpdate()
                {
                    if (_lastFlushed == null && _currentTotalWrittenBytes == -1)
                    {
                        throw new InvalidOperationException(
                            $"Try to {nameof(UpdateDatabaseStateAfterSync)} without calling {nameof(GatherInformationToStartSync)} before");
                    }
                }

                private void CallPagerSync()
                {
                    // We do the sync _outside_ of the lock, letting the rest of the stuff proceed
                    DateTime startedAt = DateTime.UtcNow;
                    var sp = Stopwatch.StartNew();
                    var dataPager = parent._waj._env.DataPager;
                    var dataPagerState = _lastFlushed.DataPagerState;
                    var options = parent._waj._env.Options;
                    var gate = options.SyncWritebackBlockSizeInMb > 0 ? options.DeviceWriteBudget : null;

                    // In trickle mode, we already initiated the writeback, so we don't need to do it again here.
                    // In drain mode, we drain first to avoid big I/O hitting all at once, causing congestion.
                    // Windows has no trickle (FlushViewOfFile waits), so it always drains, in blocks, before the sync.
                    bool drain = gate != null && (PlatformDetails.RunningOnWindows || gate.ShouldDrain());
                    Pal.WritebackStats writebackStats = drain ? parent.WritebackDirtyRanges(dataPagerState) : default;
                    TimeSpan writeback = drain ? sp.Elapsed : TimeSpan.Zero;

                    // The coming sync will cover all the dirty pages, no need for trickling to the disk
                    var resetRc = Pal.rvn_pager_reset_dirty_tracking(dataPagerState.Handle, out var resetPages, out var resetError);
                    if (resetRc != PalFlags.FailCodes.Success)
                        PalHelper.ThrowLastError(resetRc, resetError, $"Failed to reset dirty tracking of {dataPager.FileName}");

                    dataPager.Sync(dataPagerState, Interlocked.Read(ref parent._totalWrittenButUnsyncedBytes), startedAt,
                        new IoMetrics.SyncDetails(reason, drain, writebackStats.BytesWritten, writebackStats.RangesWritten, writeback));
                    gate?.RecordSyncCost(sp.Elapsed.Ticks);
                    parent._waj._env.WriteFlow.RecordSync(new WriteFlowPolicy.SyncInfo(reason, _currentTotalWrittenBytes, sp.Elapsed, writeback, drain, DateTime.UtcNow));

                    // past the mandatory cap the sync runs whatever the device state; each such line needs that much written since the last sync, so no rate limit
                    if (_currentTotalWrittenBytes > options.MaxUnsyncedBytesBeforeMandatorySync && parent._waj._logger.IsInfoEnabled)
                    {
                        parent._waj._logger.Info(
                            $"Mandatory sync of {dataPager.FileName}: {new Size(_currentTotalWrittenBytes, SizeUnit.Bytes)} were written but not synced " +
                            $"(limit {new Size(options.MaxUnsyncedBytesBeforeMandatorySync, SizeUnit.Bytes)}), the sync took {sp.Elapsed.TotalMilliseconds:#,#0} ms" +
                            (drain ? $" of which {writeback.TotalMilliseconds:#,#0} ms was the paced writeback of {new Size(writebackStats.BytesWritten, SizeUnit.Bytes)} (the device is congested)." : "."));
                    }
                    if (parent._waj._logger.IsDebugEnabled)
                    {
                        var sizeInKb = (dataPagerState.NumberOfAllocatedPages * Constants.Storage.PageSize) / Constants.Size.Kilobyte;
                        parent._waj._logger.Debug(
                            $"Sync of {sizeInKb:#,#0} kb file with {_currentTotalWrittenBytes / Constants.Size.Kilobyte:#,#0} kb dirty in {sp.Elapsed}, " +
                            $"dropped {resetPages:#,#0} dirty page hints not pushed by writeback");
                    }
                }

                private bool GatherInformationToStartSync()
                {
                    if (parent._waj._env.Disposed)
                        return false; // we have already disposed, nothing to do here

                    _lastFlushed = parent._lastFlushed;

                    if (_lastFlushed.IsValid == false)
                        return false;

                    if (_lastFlushed.DoneFlag.IsRaised())
                        // nothing was flushed since we last synced, nothing to do
                        return false;

                    _currentTotalWrittenBytes = Interlocked.Read(ref parent._totalWrittenButUnsyncedBytes);

                    if (_lastFlushed.Journal.LastTransactionId == -1)
                        return false;

                    _lastFlushed.DoneFlag.Raise();

                    parent._unsyncedPages.Clear();

                    parent._waj._env.Options.SetLastReusedJournalCountOnSync(_lastFlushed.JournalsToDelete.Count);

                    return true;
                }

                public void Dispose()
                {
                    if (_fsyncLockTaken)
                        parent._fsyncLock.Release();
                }
            }

            internal sealed class LockTaskResponsible
            {
                private readonly object _lock;
                private readonly CancellationToken _token;
                private AssignedTask _active;
                private readonly ManualResetEventSlim _waitForTaskToBeDone = new ManualResetEventSlim();

                private sealed class AssignedTask
                {
                    public readonly Func<bool> Task;
                    public readonly SingleUseFlag DoneFlag = new SingleUseFlag();
                    public Exception Error;
                    public volatile bool Result = true;

                    public AssignedTask(Func<bool> task) => Task = task;
                }

                public LockTaskResponsible(object @lock, CancellationToken token)
                {
                    _lock = @lock;
                    _token = token;
                }

#if DEBUG
                public Action OnBeforeLockEnter { get; set; }
#endif

                public bool WaitForTaskToBeDone(Func<bool> task)
                {
                    var current = new AssignedTask(task);
                    try
                    {
                        while (true)
                        {
                            var isAssigned = Interlocked.CompareExchange(ref _active, current, null) == null;
                            if (isAssigned)
                                break;

                            if (_waitForTaskToBeDone.Wait(TimeSpan.FromMilliseconds(250), _token))
                            {
                                _waitForTaskToBeDone.Reset();
                            }
                        }

                        while (true)
                        {
                            var isLockTaken = false;
#if DEBUG
                            OnBeforeLockEnter?.Invoke();
#endif
                            Monitor.TryEnter(_lock, 0, ref isLockTaken);
                            if (isLockTaken)
                            {
                                try
                                {
                                    RunTaskIfNotAlreadyRan();
                                }
                                finally
                                {
                                    Monitor.Exit(_lock);
                                }
                            }

                            if (_waitForTaskToBeDone.Wait(TimeSpan.FromMilliseconds(250), _token))
                            {
                                _waitForTaskToBeDone.Reset();
                            }

                            if (current.DoneFlag.IsRaised())
                            {
                                if (current.Error != null)
                                    throw new InvalidOperationException("The lock task failed", current.Error);
                                return current.Result;
                            }
                        }
                    }
                    catch (OperationCanceledException)
                    {
                        return false;
                    }
                }

                public void RunTaskIfNotAlreadyRan()
                {
                    AssertRunTaskWithLock();
                    var current = Interlocked.Exchange(ref _active, null);
                    if (current == null)
                        return;
                    try
                    {
                        _token.ThrowIfCancellationRequested();
                        current.Result = current.Task();
                    }
                    catch (Exception e)
                    {
                        current.Error = e;
                    }
                    finally
                    {
                        current.DoneFlag.Raise();
                        _waitForTaskToBeDone.Set();
                    }
                }

                [Conditional("DEBUG")]
                private void AssertRunTaskWithLock()
                {
                    if (Monitor.IsEntered(_lock))
                        return;

                    throw new InvalidOperationException("The task has to be under the lock");
                }
            }

            // We track the pages individually: flushes rewrite the same pages over and over (an index does it on every batch), but
            // a sync writes each page once. The count is a threshold, so a bloom filter sized for the mandatory threshold is exact enough.
            private long MarkUnsyncedPages(ReadOnlySpan<Pal.page_to_write> pages)
            {
                long unsyncedPages = 0;
                foreach (ref readonly var page in pages)
                {
                    for (long pageNumber = page.page_num; pageNumber < page.page_num + page.count_of_pages; pageNumber++)
                    {
                        unsyncedPages += _unsyncedPages.Add(pageNumber).ToInt32();
                    }
                }

                return unsyncedPages * Constants.Storage.PageSize;
            }

            private Pager.State ApplyPagesToDataFileFromScratch(ApplyLogsToDataFileState state, List<(long Start, long Count, long AllocatedInTransaction)> flushedPageRanges)
            {
                long written = 0;
                var sp = Stopwatch.StartNew();
                var options = _waj._env.Options;
                var dataPager = _waj._env.DataPager;
                var currentStateRecord = _waj._env.CurrentStateRecord;
                var dataPagerState = currentStateRecord.DataPagerState;
                int pagesFlushed = 0;
                using (var meter = options.IoMetrics.MeterIoRate(dataPager.FileName, IoMetrics.MeterType.DataFlush, 0))
                {
                    Pager.PagerTransactionState txState = default;
                    _flushBuffers.EnsureCapacity(state.Buffers.Count);
                    try
                    {
                        Span<Pal.page_to_write> pages = GetSortedPages(ref txState, state, flushedPageRanges, out written);
                        if (pages.IsEmpty)
                            return dataPagerState;

                        pagesFlushed = pages.Length;

                        dataPager.EnsureContinuous(ref dataPagerState, pages[^1].page_num, pages[^1].count_of_pages);
                        (dataPagerState.TotalAllocatedSize, dataPagerState.TotalPhysicalSpace) = dataPager.GetFileSize(dataPagerState);
                        fixed (Pal.page_to_write* ptr = pages)
                        {
                            var rc = dataPager.Write(dataPagerState.Handle, ptr, pages.Length,  out var errorCode);
                            if (rc != PalFlags.FailCodes.Success)
                            {
                                Pager.RaiseError(dataPager.FileName, errorCode, rc, dataPagerState.TotalAllocatedSize);
                            }
                        }

                        Interlocked.Add(ref _totalWrittenButUnsyncedBytes, MarkUnsyncedPages(pages));

                        TrickleWriteback(dataPager, dataPagerState);
                    }
                    finally
                    {
                        txState.InvokeDispose(_waj._env, ref dataPagerState, ref txState);
                    }

                    meter.SetFileSize(dataPagerState.TotalAllocatedSize);
                    meter.IncrementSize(written);
                }

                if (_waj._logger.IsDebugEnabled)
                    _waj._logger.Debug($"Flushed {pagesFlushed:#,#} pages to {dataPager.FileName} with {new Size(written, SizeUnit.Bytes)} in {sp.Elapsed}.");
                else if (_waj._logger.IsWarnEnabled && sp.Elapsed > options.LongRunningFlushingWarning)
                    _waj._logger.Warn($"Very long data flushing. It took {sp.Elapsed} to flush {pagesFlushed:#,#} pages to {dataPager.FileName} with {new Size(written, SizeUnit.Bytes)}.");

                return dataPagerState;
            }

            // Caller must hold _flushingLock and have synced first - punching a clean section is much cheaper on Windows (RavenDB-26910).
            // Pending holds flushed frees (older than every reader, per the flush's uptoTxIdExclusive bound) minus pages a later transaction rewrote.
            // Space reclamation only (cf. DisableSparseRegions) - failures are swallowed and never fail the sync.
            //
            // Being clean is not enough on Windows: FSCTL_SET_ZERO_DATA makes NTFS walk the whole mapped section, so a
            // single call costs seconds on a large data file regardless of how big the hole is, and NTFS holds the
            // file's paging resource exclusively while it runs - every page fault of the transaction merger queues
            // behind it. A sync cycle that punches 30 regions can therefore stall writes for a minute. When
            // PunchSparseRegionsOnIdleOnly is set we keep accumulating instead, and punch from the idle timer.
            private void ApplyPendingSparseRegions(bool onIdle)
            {
                if (_pendingSparseRegions.Count == 0)
                    return;

                if (onIdle == false && _waj._env.Options.PunchSparseRegionsOnIdleOnly)
                    return;

                // one region at a time on the idle path: each punch can take seconds, and holding the flushing lock for
                // the whole backlog would delay the first write that ends the idle period by that much. The rest is
                // picked up by the next idle tick, and dropped for now if writes resumed.
                var regions = onIdle && _waj._env.Options.PunchSparseRegionsOnIdleOnly
                    ? _pendingSparseRegions.GetRange(0, 1)
                    : _pendingSparseRegions;

                try
                {
                    MarkSparseRegionsInDataFile(regions);

                    // the flush captured the file sizes before this deferred punch - refresh the physical size that storage reports read
                    var dataPagerState = _waj._env.CurrentStateRecord.DataPagerState;
                    dataPagerState.TotalPhysicalSpace = _waj._env.DataPager.GetFileSize(dataPagerState).PhysicalSize;
                }
                catch (Exception e)
                {
                    if (_waj._logger.IsWarnEnabled)
                        _waj._logger.Warn("Failed to punch deferred sparse regions after sync; disk space reclamation skipped for this cycle.", e);
                }
                finally
                {
                    if (ReferenceEquals(regions, _pendingSparseRegions))
                        _pendingSparseRegions.Clear();
                    else
                        _pendingSparseRegions.RemoveRange(0, regions.Count);

                    Volatile.Write(ref _pendingSparseRegionsCount, _pendingSparseRegions.Count);
                }
            }

            internal bool HasPendingSparseRegions => Volatile.Read(ref _pendingSparseRegionsCount) != 0;

            /// <summary>
            /// Punches the sparse regions that <see cref="ApplyPendingSparseRegions"/> deferred while the environment was
            /// busy. Called from the idle timer, so it must never wait: the data file has to be clean already (punching a
            /// dirty section is what RavenDB-26910 made expensive), and we give up rather than contend with a flush.
            /// </summary>
            public void PunchPendingSparseRegionsOnIdle()
            {
                if (HasPendingSparseRegions == false || _waj._env.Disposed || ShouldSync)
                    return;

                var lockTaken = false;
                using (TryTakeFlushingLock(ref lockTaken))
                {
                    if (lockTaken == false || _waj._env.Disposed)
                        return;

                    // re-check under the lock: a flush may have run between the check above and here
                    if (ShouldSync)
                        return;

                    ApplyPendingSparseRegions(onIdle: true);
                }
            }

            // both lists must be sorted by Start and non-overlapping; only ranges written by a transaction newer than
            // freedInTransaction are subtracted, an older write of a freed page leaves it free
            internal static void SubtractRanges(List<(long Start, long Count)> sparseRegions, List<(long Start, long Count, long AllocatedInTransaction)> flushedPageRanges, long freedInTransaction)
            {
                if (sparseRegions.Count == 0 || flushedPageRanges.Count == 0)
                    return;

                var result = new List<(long Start, long Count)>(sparseRegions.Count);

                int i = 0;
                int j = 0;

                while (i < sparseRegions.Count)
                {
                    var (sStart, sCount) = sparseRegions[i];
                    long sEnd = sStart + sCount;

                    // no more flushed ranges left, the remaining sparse regions stay as-is
                    if (j >= flushedPageRanges.Count)
                    {
                        result.Add((sStart, sCount));
                        i++;
                        continue;
                    }

                    (long fStart, long fCount, long fAllocatedInTransaction) = flushedPageRanges[j];
                    long fEnd = fStart + fCount;

                    if (fAllocatedInTransaction <= freedInTransaction)
                    {
                        j++;
                    }
                    else if (fEnd <= sStart)
                    {
                        // flushed range is entirely before the current sparse region
                        j++;
                    }
                    else if (fStart >= sEnd)
                    {
                        // flushed range is entirely after the current sparse region
                        result.Add((sStart, sCount));
                        i++;
                    }
                    else
                    {
                        // overlap - keep the non-overlapping left segment
                        if (sStart < fStart)
                        {
                            result.Add((sStart, fStart - sStart));
                        }

                        if (sEnd > fEnd)
                        {
                            // the sparse region extends past the flushed range - evaluate the remainder against the next flushed ranges
                            sparseRegions[i] = (fEnd, sEnd - fEnd);
                            j++;
                        }
                        else
                        {
                            // the sparse region is entirely consumed by this flushed range
                            i++;
                        }
                    }
                }

                sparseRegions.Clear();
                sparseRegions.AddRange(result);
            }

            private void MarkSparseRegionsInDataFile(List<(long Start, long Count)> sparseRegions)
            {
                var currentStateRecord = _waj._env.CurrentStateRecord;
                var dataPagerState = currentStateRecord.DataPagerState;
             
                foreach (var (start, count) in sparseRegions)
                {
                    _waj._env.DataPager.SetSparseRange(dataPagerState,
                        start * Constants.Storage.PageSize,
                        count * Constants.Storage.PageSize
                    );
                }
            }

            private Span<Pal.page_to_write> GetSortedPages(ref Pager.PagerTransactionState txState, ApplyLogsToDataFileState state,
                List<(long Start, long Count, long AllocatedInTransaction)> flushedPageRanges, out long written)
            {
                written = 0;
                var lastFlushedTx = _lastFlushed.TransactionId;

                var buffers = CollectionsMarshal.AsSpan(state.Buffers);
                var pagesBuffer = _flushBuffers.Pages;
                var candidates = _flushBuffers.Candidates;
                var order = _flushBuffers.Order;
                for (var i = 0; i < buffers.Length; i++)
                {
                    candidates[i] = buffers[i].PageNumberInDataFile;
                    order[i] = i;
                }

                candidates.AsSpan(0, buffers.Length).Sort(order.AsSpan(0, buffers.Length));

                int index = 0;
                long lastEndPage = -1;
                long lastTx = -1;
                for (var i = 0; i < buffers.Length;)
                {
                    var pageNum = candidates[i];

                    var newest = order[i];
                    for (i++; i < buffers.Length && candidates[i] == pageNum; i++)
                    {
                        if (buffers[order[i]].AllocatedInTransaction > buffers[newest].AllocatedInTransaction)
                            newest = order[i];
                    }

                    ref readonly var pageValue = ref buffers[newest];
                    if (lastFlushedTx >= pageValue.AllocatedInTransaction)
                        continue;

                    Debug.Assert(pageValue.AllocatedInTransaction <= state.Record.TransactionId, "pageValue.AllocatedInTransaction <= state.Record.TransactionId");

                    var page = PreparePage(ref txState, pageValue);
                    int countOfPages = page.GetNumberOfPages();
                    Debug.Assert(pageNum == page.PageNumber, "pageNum == page.PageNumber");

                    if (pageNum < lastEndPage)
                    {
                        Debug.Assert(pageValue.AllocatedInTransaction != lastTx, "spans within one transaction are disjoint");
                        if (pageValue.AllocatedInTransaction < lastTx)
                            continue;

                        index--;
                        written -= (long)pagesBuffer[index].count_of_pages * Constants.Storage.PageSize;
                        flushedPageRanges?.RemoveAt(flushedPageRanges.Count - 1);
                    }

                    written += countOfPages * Constants.Storage.PageSize;
                    pagesBuffer[index++] = new Pal.page_to_write
                    {
                        page_num = page.PageNumber,
                        ptr = page.Pointer,
                        count_of_pages = countOfPages
                    };
                    flushedPageRanges?.Add((page.PageNumber, countOfPages, pageValue.AllocatedInTransaction));
                    lastEndPage = page.PageNumber + countOfPages;
                    lastTx = pageValue.AllocatedInTransaction;
                }

                return new Span<Pal.page_to_write>(pagesBuffer, 0, index);
            }

            private Page PreparePage(ref Pager.PagerTransactionState txState, in PageFromScratchBuffer pageValue)
            {
                byte* page = pageValue.ReadRaw(ref txState);

                if (_waj._env.Options.Encryption.IsEnabled == false)
                {
                    PageHeader* pageHeader = ((PageHeader*)page);
                    var checksum = StorageEnvironment.CalculatePageChecksum(page, pageHeader->PageNumber, out var expectedChecksum);
                    if (checksum != expectedChecksum)
                        ThrowInvalidChecksumOnPageFromScratch(pageValue.File.Number, pageValue, pageHeader, checksum, expectedChecksum);
                }

                return new Page(page);
            }

            [DoesNotReturn]
            private static void ThrowInvalidChecksumOnPageFromScratch(int scratchNumber, in PageFromScratchBuffer pagePosition, PageHeader* page, ulong checksum, ulong expectedChecksum)
            {
                var message = $"During apply logs to data, tried to copy {scratchNumber} / {pagePosition.File.Number} ({page->PageNumber}) " +
                              $"has checksum {checksum} but expected {expectedChecksum}. ";

                message += $"Page flags: {page->Flags}. ";

                if ((page->Flags & PageFlags.Overflow) == PageFlags.Overflow)
                    message += $"Overflow size: {page->OverflowSize}. ";

                throw new InvalidDataException(message);
            }

            private void UpdateFileHeaderAfterDataFileSync(
                LastFlushState flushState,
                bool ignoreLastSyncJournalMissing
                )
            {
                var lastSyncedJournal = flushState.JournalId;
                var lastSyncedTransactionId = flushState.TransactionId;
                
                Debug.Assert(lastSyncedJournal != -1);
                Debug.Assert(lastSyncedTransactionId != -1);

                var treeRootHeader = flushState.Root;
                var transactionId = flushState.TransactionId;
                var lastPageNumber = flushState.LastPageNumber;

                _waj._headerAccessor.Modify((ref FileHeader header) =>
                {
                    header.TransactionId = transactionId;
                    header.LastPageNumber = lastPageNumber;

                    header.Journal.LastSyncedJournal = lastSyncedJournal;
                    header.Journal.LastSyncedTransactionId = lastSyncedTransactionId;
                    header.Journal.Reserved1 = 0;
                    for (int i = 0; i < JournalInfo.NumberOfReservedBytes; i++)
                    {
                        header.Journal.Reserved2[i] = 0;
                    }

                    if (ignoreLastSyncJournalMissing)
                        header.Journal.Flags |= JournalInfoFlags.IgnoreMissingLastSyncJournal;
                    else
                        header.Journal.Flags &= ~JournalInfoFlags.IgnoreMissingLastSyncJournal;

                    header.Root = treeRootHeader;
                });
            }

            public void Dispose()
            {
                foreach (var journalFile in _journalsToDelete)
                {
                    // we need to release all unused journals
                    // however here we don't force them to DeleteOnClose
                    // because we didn't synced the data file yet
                    // and we will need them on a next database recovery
                    journalFile.Value.Release();
                }
            }

            public IDisposable TryTakeFlushingLock(ref bool lockTaken, TimeSpan? timeout = null)
            {
                ThrowOnFlushLockEnterWhileWriteTransactionLockIsTaken();

                if (timeout == null)
                {
                    Monitor.TryEnter(_flushingLock, ref lockTaken);
                }
                else
                {
                    Monitor.TryEnter(_flushingLock, timeout.Value, ref lockTaken);
                }

                bool localLockTaken = lockTaken;

                _ignoreLockAlreadyTaken = true;

                return new DisposableAction(() =>
                {
                    _ignoreLockAlreadyTaken = false;
                    if (localLockTaken)
                        Monitor.Exit(_flushingLock);
                });
            }

            public IDisposable TakeFlushingLock()
            {
                bool lockTaken = false;

                ThrowOnFlushLockEnterWhileWriteTransactionLockIsTaken();

                Monitor.Enter(_flushingLock, ref lockTaken);
                _ignoreLockAlreadyTaken = true;

                return new DisposableAction(() =>
                {
                    _ignoreLockAlreadyTaken = false;
                    if (lockTaken)
                        Monitor.Exit(_flushingLock);
                });
            }

            [Conditional("DEBUG")]
            private void ThrowOnFlushLockEnterWhileWriteTransactionLockIsTaken()
            {
                var currentWriteTransactionHolder = _waj._env._currentWriteTransactionIdHolder;
                var currentTxLockCount = _waj._env._transactionWriter.CurrentCount;

                if (currentWriteTransactionHolder == System.Environment.CurrentManagedThreadId)
                {
                    throw new InvalidOperationException("The flushing lock must be taken before acquiring the write transaction lock. " +
                                                        "This check is supposed to prevent potential deadlock and guarantee the same order of taking those two locks." +
                                                        $"(Thread holding the write tx lock - Name: '{NativeMemory.GetByThreadId(currentWriteTransactionHolder)?.Name}', Id: {currentWriteTransactionHolder}. " +
                                                        $"Current thread - Id: {Thread.CurrentThread.ManagedThreadId}. " +
                                                        $"Current tx lock count: {currentTxLockCount})");
                }
            }

            internal void DeleteCurrentAlreadyFlushedJournal()
            {
                if (_waj._env.Options.IncrementalBackupEnabled)
                    return;

                if (_waj._files.Count == 0)
                    return;

                if (_waj._files.Count != 1)
                    throw new InvalidOperationException("Cannot delete current journal because there is more journals being in use");

                var current = _waj._files.First();

                var logInfo = _waj._env.HeaderAccessor.Get((in FileHeader header) => header.Journal);

                if (current.Number != logInfo.LastSyncedJournal)
                    throw new InvalidOperationException(string.Format("Cannot delete current journal because it isn't last synced file. Current journal number: {0}, the last one which was synced {1}", current.Number, logInfo.LastSyncedJournal));

                if (_waj._env.CurrentReadTransactionId != logInfo.LastSyncedTransactionId)
                    throw new InvalidOperationException("Cannot delete current journal because it hasn't synced everything up to the last write transaction");

                _waj._files = _waj._files.RemoveFront(1);
                _waj.CurrentFileIsDone();

                _waj._headerAccessor.Modify((ref FileHeader header) =>
                {
                    if (current.Number != header.Journal.LastSyncedJournal)
                    {
                        throw new InvalidOperationException($"Attempted to remove a journal ({current.Number}) that hasn't been synced yet (last synced journal: {header.Journal.LastSyncedJournal})");
                    }
                    header.Journal.Reserved1 = 0;
                    for (int i = 0; i < JournalInfo.NumberOfReservedBytes; i++)
                    {
                        header.Journal.Reserved2[i] = 0;
                    }
                    header.Journal.Flags |= JournalInfoFlags.IgnoreMissingLastSyncJournal;
                });

                current.ShouldDelete = true;
                current.Release();
            }

            public void SetLastFlushed(long lastTransactionId, JournalFile journalFile, List<JournalFile> journalFiles, List<(string Path, long Journal)> pathsToSync,
                Pager.State dataPagerState)
            {
                var lastFlushedTxHeader = journalFile.GetLastReadTxHeader(lastTransactionId, _waj._env.HeaderAccessor.JournalId);
         
                var newState = new LastFlushState(lastTransactionId, 
                    journalFile, journalFiles, pathsToSync,
                    lastFlushedTxHeader.Root, lastFlushedTxHeader.LastPageNumber, dataPagerState);

                if (lastTransactionId != lastFlushedTxHeader.TransactionId)
                {
                    ThrowErrorWhenSyncingDataFile(newState, lastFlushedTxHeader.TransactionId, _waj._env);
                }
                
                Interlocked.Exchange(ref _lastFlushed, newState);

                _lastFlushTime = DateTime.UtcNow;
            }
            
            
            [DoesNotReturn]
            public static void ThrowErrorWhenSyncingDataFile(LastFlushState lastFlushed, long flushedTransactionId, StorageEnvironment env)
            {
                var message =
                    $"Error syncing the data file. The last sync tx is {lastFlushed.TransactionId}, " +
                    $"but the journal's last tx id is {flushedTransactionId}, possible file corruption?";
                Guid journalId = env.HeaderAccessor.JournalId;
                var (firstTx, lastTx, count) = lastFlushed.Journal.GetTransactionStatsFor(journalId);
                    
                if (count is not 0)
                {
                    message += $" Debug details - transaction headers count: {count}, first tx: {firstTx}, last tx: {lastTx} for: {journalId}.";
                }
                else
                {
                    message += $" Debug details - journal doesn't have transaction headers for: {journalId}.";
                }
                VoronUnrecoverableErrorException.Raise(env, message);
            }

            public void AssertJournalLockIsHeld()
            {
                Debug.Assert(Monitor.IsEntered(_flushingLock));
            }
        }

        private void CurrentFileIsDone()
        {
            _writePipeline.Drain();

            // Note, if this is a root/branch situation, the same
            // flag is used by all instances of this journal file
            CurrentFile?.DoneWriting.Raise();
            CurrentFile = null;
        }

        public (long NumberOfUncompressedPages, long NumberOf4Kbs) WriteToJournal(LowLevelTransaction tx)
        {
            lock (_writeLock)
            {
                // RavenDB-12854: in 32 bits locking/unlocking the memory is done separately for each mapping
                // we use temp tx for dealing with compression buffers pager to avoid locking (zeroing) it's content during tx dispose
                // because we might have another transaction already using it
                Pager.PagerTransactionState tempTxState = new() { IsWriteTransaction = true };
                long numberOfUncompressedPages = 0;
                long numberOf4Kbs = 0;
                TaskCompletionSource branchCommit = tx.PreparedDurableCommit;
                long branchSubmittedAt = 0;
                try
                {
                    var rootJournal = _env.Options.RootJournal ?? this;
                    if (_env.Options.RootJournal != null && rootJournal._rootJournalMergedCommitsCts is null)
                    {
                        throw new InvalidOperationException("Unable to commit as a branch if the root journal I'm associated with is not within a shared journal scope");
                    }

                    JournalStateRecord journalStateRecord = null;
                    if (tx.ShouldWriteTransactionChangesToJournal)
                    {
                        var start = Stopwatch.GetTimestamp();
                        var entry = PrepareToWriteToJournal(tx, ref tempTxState, out numberOfUncompressedPages, out var numberOfUsedCompressionBufferPages);
                        Debug.Assert(branchCommit != null, "stage 1 creates PreparedDurableCommit for every ModifiedPages commit");
                        numberOf4Kbs = entry.NumberOf4Kbs;
                        journalStateRecord = new JournalStateRecord(tx, branchCommit, entry);
                        if (this != rootJournal)
                        {
                            rootJournal.SharedJournalState.Enqueue(journalStateRecord);
                            branchSubmittedAt = Stopwatch.GetTimestamp();
                        }
                        
                        _numberOfUsedCompressionBufferPagesSinceZeroing = Math.Max(_numberOfUsedCompressionBufferPagesSinceZeroing, numberOfUsedCompressionBufferPages);

                        if (_logger.IsDebugEnabled)
                        {
                            var elapsed = Stopwatch.GetElapsedTime(start);
                            _logger.Debug(
                                $"Preparing to write tx {tx.Id} to journal with {numberOfUncompressedPages:#,#} pages ({new Size(numberOfUncompressedPages * Constants.Storage.PageSize, SizeUnit.Bytes)}) in {elapsed} with {new Size(entry.NumberOf4Kbs * 4, SizeUnit.Kilobytes)} compressed.");
                        }
                    }

                    if (this == rootJournal)
                    {
                        WriteBuffersToJournal(tx, journalStateRecord);
                    }
                    else
                    {
                        Debug.Assert(tx.ShouldWriteTransactionChangesToJournal, "ShouldWriteTransactionChangesToJournal must be true for branch commit");
                        rootJournal.SubmitBranchJournalEntry(branchCommit?.Task);
                        rootJournal._branchCommitToDurableTicks.Update(Stopwatch.GetElapsedTime(branchSubmittedAt).Ticks);
                    }

                    if (_env.Options.Encryption.IsEnabled && _env.Options.Encryption.HasExternalJournalCompressionBufferHandlerRegistration == false)
                    {
                        ZeroCompressionBuffer(ref tempTxState);
                    }

                    ReduceSizeOfCompressionBufferIfNeeded();

                    return (numberOfUncompressedPages, numberOf4Kbs);
                }
                catch (Exception e)
                {
                    // failure happened *preparing* the write, before anything was written to disk
                    // so no need for catastrophic error, the transaction rolls back cleanly, don't poison the env
                    branchCommit?.TrySetException(e);
                    tx.AcknowledgeDurableCommit();
                    throw;
                }
                finally
                {
                    tempTxState.InvokeDispose(_env, ref _compressionPagerState, ref tempTxState);
                }
            }
        }

        public IJournalMerger BranchJournalMerger;

        // root only: from a branch handing its entry to the shared journal until the root made it durable.
        // Several branches update it concurrently, a lost sample is fine for an average.
        private SimpleEwma<long> _branchCommitToDurableTicks = new(smoothing: 16);

        public TimeSpan BranchCommitToDurable => TimeSpan.FromTicks(_branchCommitToDurableTicks.Current);

        /// <summary>
        /// Called when a branch environment cannot be hard-linked because the file system
        /// hard-link limit has been reached. The environment's RootJournal is already null
        /// at call time — subsequent commits from that branch go to its own local journals.
        /// </summary>
        public Action<StorageEnvironment> OnBranchHardLinkLimitReached;

        private void SubmitBranchJournalEntry(Task commitCompleted)
        {
            Debug.Assert(_env.Options.RootJournal is null, "_env.Options.RootJournal is null");
            {
                var token = _rootJournalMergedCommitsCts.Token;
                token.ThrowIfCancellationRequested();
            }
            var handler = BranchJournalMerger;
            if(handler == null)
                throw new InvalidOperationException($"Call to {nameof(SubmitBranchJournalEntry)} when there is no handler registered for the {nameof(BranchJournalMerger)}");
           
            handler.JournalMergeSubmitted();

            // here we are going to wait for the root to do the actual write to disk
            // note that we *explicitly* do NOT use the cancellation token, since
            // we _must_ wait in the branch until the root releases us, because the
            // may be in the middle of writing from our buffer and returning here
            // will release this memory pre-maturely
            commitCompleted.GetAwaiter().GetResult();
        }

        private void WriteBuffersToJournal(LowLevelTransaction tx, JournalStateRecord rootEntry)
        {
            Debug.Assert(SharedJournalState.Entries.Length is 0 || SharedJournalState.JournalRecords.Count is 0);

            _forTestingPurposes?.OnWriteBuffersToJournal?.Invoke(SharedJournalState.MergedCommitsQueue);

            long maxLogFileSizeIn4Kbs = _env.Options.MaxLogFileSize / Constants.Storage.JournalPageSize;
            long requiredSizeIn4Kbs = 0;
            if (rootEntry != null)
            {
                SharedJournalState.PrepareForCommit(rootEntry);
                requiredSizeIn4Kbs = rootEntry.Entry.NumberOf4Kbs;
            }

            while (SharedJournalState.JournalRecords.Count < _minimumSharedJournalsMergeCount)
            {
                if (SharedJournalState.TryDequeue(out var cur) is false)
                    break;

                if (CurrentFile != null) // there is an existing journal file 
                {
                    // there is space to write the current entries, but not if we add the current entry, so flush and then create a new file
                    // note that this can also happen on the first run, when requiredSizeIn4Kbs is 0
                    if (CurrentFile.GetAvailable4Kbs(tx.CurrentStateRecord) < requiredSizeIn4Kbs + cur.Entry.NumberOf4Kbs ||
                        // This file may not be valid for this environment, so we need to create a fresh one
                        CurrentFile.IsValidFileFor(cur.Transaction.Environment) is false)
                    {
                        FlushMergedJournalEntries(tx, requiredSizeIn4Kbs);
                        requiredSizeIn4Kbs = 0;
                        CurrentFileIsDone();
                    }
                }
                // there is no file available, so we want to buffer as much as possible, but not cross
                // the maximum log file size by batching entries
                else if (requiredSizeIn4Kbs + cur.Entry.NumberOf4Kbs >= maxLogFileSizeIn4Kbs)
                {
                    FlushMergedJournalEntries(tx, requiredSizeIn4Kbs);
                    requiredSizeIn4Kbs = 0;
                    CurrentFileIsDone();
                }

                requiredSizeIn4Kbs += cur.Entry.NumberOf4Kbs;
                SharedJournalState.PrepareForCommit(cur);
            }

            FlushMergedJournalEntries(tx, requiredSizeIn4Kbs);

            if (SharedJournalState.IsEmpty is false)
            {
                // we may have bailed early to ensure low latency for
                // the root env, so we tell the merger it has more work still...
                BranchJournalMerger?.JournalMergeSubmitted();
            }
        }

        private void FlushMergedJournalEntries(LowLevelTransaction tx, long requiredSizeIn4Kbs)
        {
            if (SharedJournalState.JournalRecords.Count is 0)
                return;

            if (CurrentFile == null ||
                CurrentFile.GetAvailable4Kbs(tx.CurrentStateRecord) < requiredSizeIn4Kbs)
            {
                CurrentFileIsDone();
                CurrentFile = NextFile(requiredSizeIn4Kbs + JournalHeaderRecord.SizeIn4Kb);
                if (_logger.IsDebugEnabled)
                    _logger.Debug($"New journal file created {CurrentFile.Number:D19} with size {CurrentFile.JournalSize}");
            }

            Dictionary<JournalStateRecord, Exception> failedBranchRecords = null;

            foreach (var rec in SharedJournalState.JournalRecords)
            {
                var environment = rec.Transaction.Environment;
                JournalFile journalFile;
                bool alreadyExists;
                try
                {
                    journalFile = environment.Journal.EnsureRegistered(CurrentFile, out alreadyExists);
                }
                catch (HardLinkLimitExceededException ex)
                {
                    // Switch to unshared journal mode and fail only this branch's commit. The branch
                    // is supposed to retry and write directly to its own Journals/ directory. Its data entry
                    // remains in SharedJournalState.Entries and will be written to the root journal
                    // as a phantom - this is safe because recovery filters transactions by JournalId,
                    // so neither root nor branch will apply the phantom during recovery.
                    //
                    // We must defer setting the exception until after the write operation here; otherwise the branch
                    // wakes up and its next commit reuses the journal_entry buffer that the root is
                    // still writing from.
                    environment.Options.RootJournal = null;
                    OnBranchHardLinkLimitReached?.Invoke(environment);
                    failedBranchRecords ??= new Dictionary<JournalStateRecord, Exception>();
                    failedBranchRecords[rec] = ex;
                    continue;
                }

                rec.Transaction.WrittenToJournalNumber = journalFile.Number;
                journalFile.SetTransactionFrom(rec.Entry);
                if (alreadyExists)
                    continue;

                // here we need to register the new journal file link as a journal entry so on recovery, we'll
                // know to restore any dropped hard links that may have been lost (since we are *not* calling fsync()
                // on the directory during the creation of the link)
                string relativePath = Path.GetRelativePath(
                    CurrentFile.JournalWriter.FileName.FullPath,
                    journalFile.JournalWriter.FileName.FullPath);
                _linkedJournalsRecord.Add(relativePath, environment.HeaderAccessor.JournalId);

                if (environment.Options is StorageEnvironmentOptions.DirectoryStorageEnvironmentOptions)
                {
                    _linkedJournalsRecord.RegisterNewJournal(
                        environment.Options.JournalPath.ToFullPath(),
                        CurrentFile.Number
                    );
                }
            }

            if (_linkedJournalsRecord.HasEntries)
            {
                var entry = _linkedJournalsRecord.CreateEntry();
                if (_env.Options.Encryption.IsEnabled)
                    EncryptTransaction((byte*)entry.Base);

                requiredSizeIn4Kbs += entry.NumberOf4Kbs;
                SharedJournalState.PrepareForCommit(entry);
                long available4Kbs = CurrentFile.GetAvailable4Kbs(tx.CurrentStateRecord);
                // This should be rare, we have a full journal, and we _had_ enough space, but not enough after we 
                // included the linked journal record. So we have to extend the file size directly before issuing the 
                // actual write.
                if (available4Kbs < requiredSizeIn4Kbs)
                {
                    long newSize = (CurrentFile.JournalWriter.NumberOfAllocated4Kb - available4Kbs + requiredSizeIn4Kbs) * 4 * Constants.Size.Kilobyte;
                    _writePipeline.Drain();
                    CurrentFile.JournalWriter.Truncate(newSize);
                    if (_logger.IsDebugEnabled)
                        _logger.Debug($"Journal file {CurrentFile.Number:D19} was extended to size {CurrentFile.JournalSize} to allow the linked journals entry");
                }
            }
            
            var entries = SharedJournalState.Entries;

            var currentIncarnation = CurrentFile.Incarnation;
            var incarnationTag = TransactionHeader.IncarnationTag(currentIncarnation);
            foreach (var entry in entries) // stamp the tx headers with the file guid, to allow journal reuse
            {
                var entryHeader = (TransactionHeader*)entry.Base;
                entryHeader->JournalId = entryHeader->JournalId.Xor(currentIncarnation);
                entryHeader->Hash ^= incarnationTag;
            }

            long totalNumberOf4Kbs = 0;
            foreach (var entry in entries)
                totalNumberOf4Kbs += entry.NumberOf4Kbs;

            var writePosIn4Kbs = CurrentFile.GetWritePosIn4KbPosition(tx.CurrentStateRecord);
            long positionIn4Kbs = writePosIn4Kbs + totalNumberOf4Kbs;

            _transactionsForCurrentWrite.Clear();

            foreach (var rec in SharedJournalState.JournalRecords)
            {
                if (failedBranchRecords != null && failedBranchRecords.ContainsKey(rec))
                    continue; // hard-link fallback: exception will be set below, after the write.

                var llt = rec.Transaction;
                var environment = llt.Environment;
                var header = (TransactionHeader*)rec.Entry.Base;

                if (rec.Tcs.Task.IsCompleted)
                {
                    // indicates that there is no env _to_ report to, we still write to the jounral, but we'll let recovery deal with any holes as corruption
                    header->DurableTxIdDeltaAtSubmit = 0;
                    continue;
                }

                header->SetLastDurableTxIdAtSubmit(environment.DurableTransactionId);

                _transactionsForCurrentWrite.Add(llt);

                llt.UpdateJournal(llt.WrittenToJournalNumber, positionIn4Kbs);
            }

            CurrentFile.LastTransactionId = tx.Id;

            // We must update the _root_ transaction as well here, since if we have a batch
            // that does not include the root env, then we have to update the position of
            // the journal writer
            tx.UpdateJournal(CurrentFile.Number, positionIn4Kbs);

            var start = Stopwatch.GetTimestamp();

            tx._forTestingPurposes?.ActionToCallJustBeforeWritingToJournal?.Invoke();

            if (tx.IsAsyncCommit && _env.WriteFlow.CanPipeline(totalNumberOf4Kbs))
                _writePipeline.SubmitPipelined(CurrentFile, writePosIn4Kbs, entries, totalNumberOf4Kbs, _transactionsForCurrentWrite, tx.BatchOperations);
            else
                _writePipeline.WriteInline(CurrentFile, writePosIn4Kbs, entries, totalNumberOf4Kbs, _transactionsForCurrentWrite, tx.BatchOperations);

            var elapsed = Stopwatch.GetElapsedTime(start);

            MaybePrepareNextJournal(positionIn4Kbs);

            SharedJournalState.Reset();

            if (failedBranchRecords != null)
            {
                foreach (var (rec, ex) in failedBranchRecords)
                {
                    // deliberately not FailDurableCommit: because this is *not* a catastrophic failure
                    // the environment survives this & already fell back to standalone journaling
                    rec.Tcs.TrySetException(ex);
                    rec.Transaction.AcknowledgeDurableCommit();
                }
            }

            if (_logger.IsDebugEnabled)
                _logger.Debug(
                    $"Writing {new Size(4 * requiredSizeIn4Kbs, SizeUnit.Kilobytes)} to journal {CurrentFile.Number:D19} took {elapsed} with journal entries from {SharedJournalState.JournalRecords.Count:##,###} environments");

            if (CurrentFile.GetAvailable4Kbs(tx.CurrentStateRecord) == 0)
            {
                // the file is complete, the next batch rolls - last chance to have the pool ready
                PrepareNextJournalInBackground(DateTime.UtcNow - _lastFile >= JournalSizeDoublingWindow);
                CurrentFileIsDone();
            }
        }

        private bool _alreadyCheckedIfLatestJournalFileIsLinked; 

        /// <summary>
        /// This is effectively single threaded, even though it is used _across_ environments.
        /// If we have a single root environment, then the write lock protect it, as usual.
        /// Across environments, this is only called from the _root_ environment, across all branches,
        /// so this is safe to use without worrying about concurrency
        /// </summary>
        private JournalFile EnsureRegistered(JournalFile journalFile, out bool alreadyExists)
        {
            ref var matchingJournal = ref CollectionsMarshal.GetValueRefOrAddDefault(journalFile.RegisteredEnvironments, _env, out alreadyExists);
            if (alreadyExists)
            {
                if (_files.Contains(matchingJournal))
                    return matchingJournal;

                // We may have removed the journal from the list of files (in DeleteCurrentAlreadyFlushedJournal), but in a shared
                // journal setup, we may end up being linked to the _same_ file, in this case, we need to re-add it.
                alreadyExists = false;
            }

            string existingJournalFileName;
            if (_alreadyCheckedIfLatestJournalFileIsLinked is false)
            {
                _alreadyCheckedIfLatestJournalFileIsLinked = true;
                if (_env.Options.IsLinked(_journalIndex, journalFile.JournalWriter.FileName.FullPath, out existingJournalFileName))
                {
                    // The file is already linked, so we can reuse the file link
                    matchingJournal = AddJournal(_journalIndex, isHardLinked: true);
                    return matchingJournal;
                }
            }

            long journalIndex = _journalIndex + 1;

            _env.Options.LinkFiles(journalIndex,journalFile.JournalWriter.FileName.FullPath, out existingJournalFileName);
            matchingJournal = AddJournal(journalIndex, isHardLinked: true);

            // we modify the in memory state _after_ we created the file, because we have to make sure that
            // we have created it successfully first.
            _journalIndex++;

            return matchingJournal;

            JournalFile AddJournal(long index, bool isHardLinked)
            {
                var journalWriter = _env.Options.CreateJournalWriterForBranchEnvironment(index, existingJournalFileName, journalFile);
                var journal = new JournalFile(journalWriter, index, FrozenSet<Guid>.Empty)
                {
                    IsHardLinked = isHardLinked,
                    Incarnation = journalFile.Incarnation,
                    SourceJournalNumber = journalFile.Number
                };
                journal.NewlyCreatedFile = true;
                journal.DoneWriting = journalFile.DoneWriting;
                journal.AddRef();
                _files = _files.Append(journal);
                return journal;
            }
        }


        /// Journal Entry format:
        /// ┌─────────────────────────────────────────────────────────────┐
        /// │ TransactionHeader                                           │
        /// │ - TransactionId, PageCount, Hash, CompressedSize, etc.      │
        /// ├─────────────────────────────────────────────────────────────┤
        /// │ TransactionHeaderPageInfo[] (array of page metadata)        │
        /// │ - PageNumber, Size, DiffSize, IsNewDiff for each page       │
        /// ├─────────────────────────────────────────────────────────────┤
        /// │ Modified Pages Data (for each page in transaction)          │
        /// │ - Page Number (long)                                        │
        /// │ - Page Data (full page or diff, depending on encryption)    │
        /// │   * If encrypted: full page content                         │
        /// │   * If not encrypted: diff against previous version         │
        /// │ - Repeat for each modified page...                          │
        /// ├─────────────────────────────────────────────────────────────┤
        /// │ Free Pages Section (if there were any)                      │
        /// │ - FreePagesHeader (NumberOfPages, EncodedSectionsCount)     │
        /// │ - Encoded Data (FastPFor compressed sections)               │
        /// │ - EncodedFreePagesSection[] (section sizes, at the end)     │
        /// └─────────────────────────────────────────────────────────────┘
        private Pal.journal_entry PrepareToWriteToJournal(LowLevelTransaction tx, ref Pager.PagerTransactionState txState, out long numberOfUncompressedPages, 
            out int totalNumberOfUsedCompressionBufferPages)
        {
            var txPages = CollectionsMarshal.AsSpan(tx.GetTransactionPages());
            var numberOfPages = txPages.Length;
            var pagesCountIncludingAllOverflowPages = tx.PagesCountIncludingAllOverflowPages;

            var sizeOfPagesHeader = numberOfPages * sizeof(TransactionHeaderPageInfo);
            var overhead = sizeOfPagesHeader + (long)numberOfPages * sizeof(long);
            var overheadInPages = checked((int)(overhead / Constants.Storage.PageSize + (overhead % Constants.Storage.PageSize == 0 ? 0 : 1)));

            const int transactionHeaderPageOverhead = 1;
            var pagesRequired = (transactionHeaderPageOverhead + pagesCountIncludingAllOverflowPages + overheadInPages);
            
            var freedPages = tx.GetFreedPages();

            if (freedPages is { Count: > 0 })
            {
                // we need to remove the freed pages that were reused and modified later on during the transaction
                foreach (ref readonly var page in txPages)
                {
                    for (int i = 0; i < page.NumberOfPages; i++)
                    {
                        freedPages.Remove(page.PageNumberInDataFile + i);
                    }
                }

                if (freedPages.Count > 0)
                {
                    var freePagesOverhead = freedPages.Count * sizeof(long) * 2; // twice as much as the number of pages guarantees enough space for the encoding
                    var freePagesOverheadInPages = checked(freePagesOverhead / Constants.Storage.PageSize + (freePagesOverhead % Constants.Storage.PageSize == 0 ? 0 : 1));
                    
                    pagesRequired += freePagesOverheadInPages;
                }
            }
            
            if (_is32Bit)
            {
                pagesRequired = AdjustPagesRequiredFor32Bits(pagesRequired);
            }

            ReplaceCompressionPagerIfNeeded(RequiredBufferSizeForCompressionOf(pagesRequired));

            try
            {
                _compressionPager.EnsureContinuous(ref _compressionPagerState, 0, pagesRequired);
                Debug.Assert(_compressionPagerState.TotalAllocatedSize >= pagesRequired * Constants.Storage.PageSize, "_compressionPagerState.TotalAllocatedSize >= pagesRequired* Constants.Storage.PageSize");
            }
            catch (InsufficientMemoryException)
            {
                // RavenDB-10830: failed to lock memory of temp buffers in encrypted db, let's create new file with initial size

                ReplaceCompressionPager(_env.Options.InitialFileSize ?? _env.Options.InitialLogFileSize);
                _lastCompressionBufferReduceCheck = DateTime.UtcNow;
                throw;
            }

            _compressionPager.EnsureMapped(_compressionPagerState, ref txState, 0, pagesRequired);
            var stateOfThePagerForPagesToBeCompressed = _compressionPagerState;
            var txHeaderPtr = _compressionPager.MakeWritable(_compressionPagerState,
                _compressionPager.AcquireRawPagePointer(_compressionPagerState, ref txState, 0)
            );
            var txPageInfoPtr = txHeaderPtr + sizeof(TransactionHeader);
            var pagesInfo = (TransactionHeaderPageInfo*)txPageInfoPtr;

            var write = txPageInfoPtr + sizeOfPagesHeader;
            var pageSequentialNumber = 0;
            var pagesEncountered = 0;
            foreach (ref readonly var txPage in txPages)
            {
                var scratchPage = txPage.ReadWritable(ref tx.PagerTransactionState);
                var pageHeader = (PageHeader*)scratchPage;

                // When encryption is off, we do validation by checksum
                if (_env.Options.Encryption.IsEnabled == false)
                {
                    pageHeader->Checksum = StorageEnvironment.CalculatePageChecksum(scratchPage, pageHeader->PageNumber, pageHeader->Flags, pageHeader->OverflowSize);
                }

                ref TransactionHeaderPageInfo transactionHeaderPageInfo = ref pagesInfo[pageSequentialNumber];
                transactionHeaderPageInfo.PageNumber = pageHeader->PageNumber;

                *(long*)write = pageHeader->PageNumber;
                write += sizeof(long);

                if (_env.Options.Encryption.IsEnabled == false)
                {
                    _diffPage.Output = write;

                    int diffPageSize = txPage.NumberOfPages * Constants.Storage.PageSize;
                    pagesEncountered += txPage.NumberOfPages;
                    Debug.Assert(pagesEncountered <= pagesCountIncludingAllOverflowPages);
                    if (txPage.PreviousVersion.IsValid)
                    {
                        _diffPage.ComputeDiff(txPage.PreviousVersion.Pointer, scratchPage, diffPageSize);
                    }
                    else
                    {
                        _diffPage.ComputeNew(scratchPage, diffPageSize);
                    }

                    write += _diffPage.OutputSize;
                    transactionHeaderPageInfo.Size = _diffPage.OutputSize == 0 ? 0 : diffPageSize;
                    transactionHeaderPageInfo.IsNewDiff = txPage.PreviousVersion.IsValid == false;
                    transactionHeaderPageInfo.DiffSize = _diffPage.IsDiff ? _diffPage.OutputSize : 0;
                    Debug.Assert(Math.Max(transactionHeaderPageInfo.Size, transactionHeaderPageInfo.DiffSize) <= diffPageSize);
                }
                else
                {
                    // If encryption is enabled we cannot use diffs in the journal. 
                    // When recovering, we need to compare the page (diff) from the journal to the page on the data file.
                    // To do that we need to first decrypt the page from the data file, but what happens if it was only partially 
                    // written when we crashed? We cannot decrypt partial data, therefore we cannot compare the diff to the plaintext on disk.
                    // The solution is to write the full page to the journal and when recovering, copy the full page to the data file. 
                    int size = txPage.NumberOfPages * Constants.Storage.PageSize;
                    pagesEncountered += txPage.NumberOfPages;
                    Debug.Assert(pagesEncountered <= pagesCountIncludingAllOverflowPages);

                    Memory.Copy(write, scratchPage, size);

                    write += size;
                    transactionHeaderPageInfo.Size = size;
                    transactionHeaderPageInfo.DiffSize = 0;
                }
                ++pageSequentialNumber;
            }

            ref var txHeader = ref tx.TransactionHeader;
            
            if (freedPages is { Count: > 0 })
            {
                var totalAllocatedBytes = (long)pagesRequired * Constants.Storage.PageSize;
                var availableSpace = totalAllocatedBytes - (write - txHeaderPtr);
                
                var encodedFreePagesSize = EncodeFreePages(freedPages, write, availableSpace, tx.Allocator);
                write += encodedFreePagesSize;
                
                txHeader.Flags |= TransactionPersistenceModeFlags.HasFreePages;
            }

            var totalSizeWritten = write - txPageInfoPtr;

            long compressedLen = 0;

            // We want to do compression when the size of the data to store is bigger than the threshold.
            // On NVMe devices, writing the full data to disk is _faster_ than compressing it first.
            var compressTxAboveSizeInBytes = _env.WriteFlow.GetCompressTxAboveSizeInBytes(_env.Options.CompressTxAboveSizeInBytes);
            var performCompression = totalSizeWritten > compressTxAboveSizeInBytes;
            var compressionAlgorithm = ResolveJournalCompressionAlgorithm();
            if (performCompression)
            {
                var outputBufferSize = compressionAlgorithm == JournalCompressionAlgorithm.Zstd
                    ? ZstdLib.GetMaxCompression(totalSizeWritten)
                    : LZ4.MaximumOutputLength(totalSizeWritten);
                int outputBufferInPages = checked((int)((outputBufferSize + sizeof(TransactionHeader)) / Constants.Storage.PageSize +
                                                        ((outputBufferSize + sizeof(TransactionHeader)) % Constants.Storage.PageSize == 0 ? 0 : 1)));

                _maxNumberOfPagesRequiredForCompressionBuffer = Math.Max(pagesRequired + outputBufferInPages, _maxNumberOfPagesRequiredForCompressionBuffer);
                totalNumberOfUsedCompressionBufferPages = pagesRequired + outputBufferInPages;

                var totalSizeWrittenPlusTxHeader = totalSizeWritten + sizeof(TransactionHeader);
                var pagesWritten = (totalSizeWrittenPlusTxHeader / Constants.Storage.PageSize) +
                                   (totalSizeWrittenPlusTxHeader % Constants.Storage.PageSize == 0 ? 0 : 1);

                try
                {
                    // IMPORTANT: The memory we got in the previous call to AcquirePagePointer() is associated with the _compressionPagerState
                    // which may *change* because we are extending the file. We need to *ensure* that we keep hold of that state until the
                    // end of this method, to avoid releasing the buffer too early when the state's finalizer is running. This is why we
                    // have the stateOfThePagerForPagesToBeCompressed held there
                    Debug.Assert(stateOfThePagerForPagesToBeCompressed != null, "Read the comment above!");
                    _compressionPager.EnsureContinuous(ref _compressionPagerState, pagesWritten, outputBufferInPages);
                    Debug.Assert(_compressionPagerState.TotalAllocatedSize >= (pagesWritten + outputBufferInPages) * Constants.Storage.PageSize,
                        "_compressionPagerState.TotalAllocatedSize >= (pagesWritten+outputBufferInPages)* Constants.Storage.PageSize");
                }
                catch (InsufficientMemoryException)
                {
                    // RavenDB-10830: failed to lock memory of temp buffers in encrypted db, let's create new file with initial size

                    ReplaceCompressionPager(_env.Options.InitialFileSize ?? _env.Options.InitialLogFileSize);
                    _lastCompressionBufferReduceCheck = DateTime.UtcNow;
                    throw;
                }

                _compressionPager.EnsureMapped(_compressionPagerState, ref tx.PagerTransactionState, pagesWritten, outputBufferInPages);

                txHeaderPtr = _compressionPager.MakeWritable(_compressionPagerState,
                    _compressionPager.AcquireRawPagePointer(_compressionPagerState, ref tx.PagerTransactionState, pagesWritten)
                );
                var compressionBuffer = txHeaderPtr + sizeof(TransactionHeader);

                var path = CurrentFile?.JournalWriter?.FileName?.FullPath ?? _env.Options.GetJournalPath(Math.Max(0, _journalIndex))?.FullPath;
                using (var metrics = _env.Options.IoMetrics.MeterIoRate(path, IoMetrics.MeterType.Compression, 0)) // Note that the last journal may be replaced if we switch journals, however it doesn't affect web graph
                {
                    int compressionAcceleration = _env.Options.JournalsCompressionAcceleration;
                    compressedLen = compressionAlgorithm == JournalCompressionAlgorithm.Zstd
                        ? ZstdLib.CompressWithLevel(txPageInfoPtr, totalSizeWritten, compressionBuffer, outputBufferSize, level: 1)
                        : LZ4.Encode64LongBuffer(txPageInfoPtr, compressionBuffer, totalSizeWritten, outputBufferSize, compressionAcceleration);

                    metrics.SetCompressionResults(totalSizeWritten, compressedLen, compressionAcceleration,
                        compressionAlgorithm == JournalCompressionAlgorithm.Zstd ? nameof(JournalCompressionAlgorithm.Zstd) : nameof(JournalCompressionAlgorithm.Lz4));
                }

                if (compressedLen >= totalSizeWritten)
                {
                    _compressionPager.EnsureMapped(_compressionPagerState, ref tx.PagerTransactionState, 0, checked((int)pagesWritten));
                    // txHeaderPtr may have changed because we extended the file, so we need to re-acquire it from the current state
                    txHeaderPtr = _compressionPager.MakeWritable(_compressionPagerState,
                        _compressionPager.AcquireRawPagePointer(_compressionPagerState, ref tx.PagerTransactionState, 0)
                    );
                    performCompression = false;
                }
            }
            else
            {
                _maxNumberOfPagesRequiredForCompressionBuffer = Math.Max(pagesRequired, _maxNumberOfPagesRequiredForCompressionBuffer);
                totalNumberOfUsedCompressionBufferPages = pagesRequired;
            }

            // We need to account for the transaction header as part of the total length.
            var totalSize = performCompression ? compressedLen : totalSizeWritten;
            var totalLength = totalSize + sizeof(TransactionHeader);
            var remainder = totalLength % (4 * Constants.Size.Kilobyte);
            int entireBuffer4Kbs = checked((int)((totalLength / (4 * Constants.Size.Kilobyte)) + (remainder == 0 ? 0 : 1)));

            if (remainder != 0)
            {
                // zero the remainder of the page
                Memory.Set(txHeaderPtr + totalLength, 0, 4 * Constants.Size.Kilobyte - remainder);
            }

            var reportedCompressionLength = performCompression ? compressedLen : -1;

            txHeader.CompressedSize = reportedCompressionLength;
            if (performCompression && compressionAlgorithm == JournalCompressionAlgorithm.Zstd)
                txHeader.TxMarker |= TransactionMarker.ZstdCompressed;
            txHeader.UncompressedSize = totalSizeWritten;
            txHeader.PageCount = numberOfPages;
            txHeader.JournalId = _headerAccessor.JournalId;
            
            if (_env.Options.Encryption.IsEnabled == false)
            {
                if (performCompression)
                    txHeader.Hash = Hashing.XXHash64.Calculate(txHeaderPtr + sizeof(TransactionHeader), (ulong)compressedLen, (ulong)txHeader.TransactionId);
                else
                    txHeader.Hash = Hashing.XXHash64.Calculate(txPageInfoPtr, (ulong)totalSizeWritten, (ulong)txHeader.TransactionId);
            }
            else
            {
                // if encryption is enabled, we are already validating the tx using
                // the AEAD method, so no need to do it twice
                txHeader.Hash = 0;
            }

            // Copy the transaction header to the output buffer. 
            Unsafe.Copy(txHeaderPtr, ref txHeader);
            Debug.Assert(((long)txHeaderPtr % (4 * Constants.Size.Kilobyte)) == 0, "Memory must be 4kb aligned");

            if (_env.Options.Encryption.IsEnabled)
                EncryptTransaction(txHeaderPtr);

            GC.KeepAlive(stateOfThePagerForPagesToBeCompressed);
            numberOfUncompressedPages = pagesCountIncludingAllOverflowPages;
            return new Pal.journal_entry
            {
                Base = txHeaderPtr,
                NumberOf4Kbs = entireBuffer4Kbs,
            };
        }

        private const int PagesIn1Mb = Constants.Size.Megabyte / Constants.Storage.PageSize;

        /// <summary>
        /// The idea of this function is to calculate page sizes that will cause less fragmentation in 32 bit mode
        /// for allocation smaller than 1MB we will allocate the next power of 2
        /// for allocation larger than 1MB we will alligned them to be MB alligned 
        /// </summary>
        /// <param name="pagesRequired"></param>
        /// <returns></returns>
        private static int AdjustPagesRequiredFor32Bits(int pagesRequired)
        {
            var bytes = (long)pagesRequired * Constants.Storage.PageSize;
            if (bytes < Constants.Size.Megabyte / 2)
            {
                pagesRequired = (int)Bits.PowerOf2(bytes) / Constants.Storage.PageSize;
            }
            else
            {
                pagesRequired = pagesRequired - pagesRequired % PagesIn1Mb + PagesIn1Mb;
            }

            return pagesRequired;
        }

        internal static readonly byte[] Context = Encoding.UTF8.GetBytes("Txn-Acid");

        private void EncryptTransaction(byte* fullTxBuffer)
        {
            var txHeader = (TransactionHeader*)fullTxBuffer;

            txHeader->Flags |= TransactionPersistenceModeFlags.Encrypted;
            txHeader->Hash = 0; // the AEAD validates the entry, Hash carries only the incarnation tag
            ulong macLen = (ulong)Sodium.crypto_aead_xchacha20poly1305_ietf_abytes();
            var subKeyLen = Sodium.crypto_aead_xchacha20poly1305_ietf_keybytes();
            var subKey = stackalloc byte[(int)subKeyLen];
            fixed (byte* mk = _env.Options.Encryption.MasterKey)
            fixed (byte* ctx = Context)
            {
                var num = txHeader->TransactionId;
                if (Sodium.crypto_kdf_derive_from_key(subKey, subKeyLen, (ulong)num, ctx, mk) != 0)
                    throw new InvalidOperationException("Unable to generate derived key");
            }

            var npub = fullTxBuffer + TransactionHeader.NonceOffset;
            Sodium.randombytes_buf(npub, (UIntPtr)TransactionHeader.NonceSize);

            var size = txHeader->CompressedSize != -1 ? txHeader->CompressedSize : txHeader->UncompressedSize;

            var rc = Sodium.crypto_aead_xchacha20poly1305_ietf_encrypt_detached(
                fullTxBuffer + TransactionHeader.SizeOf,
                fullTxBuffer + TransactionHeader.SizeOf - macLen,
                &macLen,
                fullTxBuffer + TransactionHeader.SizeOf,
                (ulong)size,
                fullTxBuffer,
                (ulong)(TransactionHeader.SizeOf - TransactionHeader.NonceOffset),
                null,
                npub,
                subKey
            );

            Debug.Assert(macLen == (ulong)Sodium.crypto_aead_xchacha20poly1305_ietf_abytes());

            if (rc != 0)
                throw new InvalidOperationException("Failed to call crypto_aead_xchacha20poly1305_ietf_encrypt, rc = " + rc);
        }

        private long _compressionMemoryReserved;

        private static long RequiredBufferSizeForCompressionOf(long pagesRequired)
        {
            // as PrepareToWriteToJournal lays it out: the input takes up to pagesRequired pages, the compressed output the pages after it
            long inputSize = pagesRequired * Constants.Storage.PageSize;
            long outputSize = Math.Max(ZstdLib.GetMaxCompression(inputSize), LZ4.MaximumOutputLength(inputSize)) + sizeof(TransactionHeader);
            long outputPages = (outputSize + Constants.Storage.PageSize - 1) / Constants.Storage.PageSize;
            return (pagesRequired + outputPages) * Constants.Storage.PageSize;
        }

        private static long ToAnonymousGranularity(long size) => 
            (size + Pager.AnonymousGranularity - 1) / Pager.AnonymousGranularity * Pager.AnonymousGranularity;

        private bool TryReserveCompressionMemory(long size)
        {
            size = ToAnonymousGranularity(size);
            if (_env.Options.RunningOn32Bits || size > _env.Options.MaxScratchBufferSize)
                return false;

            if (size <= _compressionMemoryReserved)
                return true;

            var budget = _env.Options.CompressionMemoryBudget;
            if (budget.UnderPressure || budget.TryReserve(size - _compressionMemoryReserved) == false)
                return false;

            _compressionMemoryReserved = size;
            return true;
        }

        private void ReturnCompressionMemoryReservation()
        {
            // the memory was returned when the pager was disposed by the caller
            var reserved = Interlocked.Exchange(ref _compressionMemoryReserved, 0);
            if (reserved != 0)
                _env.Options.CompressionMemoryBudget.Release(reserved);
        }

        // in memory when the budget takes it, a temporary file otherwise
        private (Pager Pager, Pager.State State) CreateCompressionPager(long initialSize)
        {
            Debug.Assert(Monitor.IsEntered(_writeLock) || _compressionPager == null, "CreateCompressionPager must be called under _writeLock");

            var name = $"compression.{_compressionPagerCounter++:D10}{StorageEnvironmentOptions.DirectoryStorageEnvironmentOptions.BuffersFileExtension}";
            if (TryReserveCompressionMemory(initialSize) == false)
                return _env.Options.CreateTemporaryBufferPager(name, initialSize, encrypted: false);

            var flags = Pal.OpenFileFlags.None;
            if (_env.Options.Encryption.IsEnabled)
            {
                // the buffer holds the transaction in plain text until it is encrypted, so it must not be paged out
                flags |= Pal.OpenFileFlags.LockMemory;
                if (_env.Options.DoNotConsiderMemoryLockFailureAsCatastrophicError)
                    flags |= Pal.OpenFileFlags.DoNotConsiderMemoryLockFailureAsCatastrophicError;
            }

            try
            {
                return Pager.CreateAnonymous(_env.Options, _env.Options.TempPath.Combine(name).FullPath,
                    initialSize, _env.Options.MaxScratchBufferSize, flags);
            }
            catch
            {
                ReturnCompressionMemoryReservation();
                throw;
            }
        }

        // a commit that the budget cannot take goes through a temporary file, the next one that it can take goes back to memory
        private void ReplaceCompressionPagerIfNeeded(long requiredSize)
        {
            if (_compressionPager.IsAnonymous == TryReserveCompressionMemory(requiredSize))
                return;

            ReplaceCompressionPager(requiredSize);
        }

        private DateTime _lastCompressionBufferReduceCheck = DateTime.UtcNow;
        private readonly bool _is32Bit;

        private void ReduceSizeOfCompressionBufferIfNeeded(bool forceReduce = false)
        {
            Debug.Assert(Monitor.IsEntered(_writeLock), "ReduceSizeOfCompressionBufferIfNeeded must be called under _writeLock");

            if (_disposeRunner.DisposedRequested)
            {
                // the journal is being torn down, possibly by a thread blocked on _writeLock right now - swapping the
                // pager can only leak it or throw from here on
                return;
            }

            var maxSize = _env.Options.MaxScratchBufferSize;
            if (_compressionPager.IsAnonymous)
            {
                // the memory goes back to the budget when the environment is idle or the budget runs short
                var initialSize = _env.Options.InitialFileSize ?? _env.Options.InitialLogFileSize;
                if ((forceReduce || _env.Options.CompressionMemoryBudget.UnderPressure) && _compressionMemoryReserved > ToAnonymousGranularity(initialSize))
                    ReplaceCompressionPager(initialSize);
                else if (_env.Options.Encryption.IsEnabled == false)
                {
                    _compressionPager.DiscardWholeFile(_compressionPagerState);
                }

                return;
            }

            if (ShouldReduceSizeOfCompressionPager(maxSize, forceReduce) == false)
            {
                // PERF: Compression buffer will be reused, it is safe to discard the content to clear the modified bit.
                // For encrypted databases, discarding locked memory is *expensive*, so we avoid it
                if (_env.Options.Encryption.IsEnabled == false)
                    _compressionPager.DiscardWholeFile(_compressionPagerState);

                return;
            }

            // the compression pager is too large, we probably had a big transaction and now can
            // free all of that and come back to more reasonable values.
            if (forceReduce == false && _logger.IsInfoEnabled)
            {
                _logger.Info(
                    $"Compression buffer: {_compressionPager} has reached size {new Size(_compressionPagerState.NumberOfAllocatedPages * Constants.Storage.PageSize, SizeUnit.Bytes)} which is more than the maximum size " +
                    $"of {new Size(maxSize, SizeUnit.Bytes)}. Will trim it now to the max size allowed. If this is happen on a regular basis," +
                    " consider raising the limit (MaxScratchBufferSize option control it), since it can cause performance issues");
            }

            _lastCompressionBufferReduceCheck = DateTime.UtcNow;

            ReplaceCompressionPager(_env.Options.InitialFileSize ?? _env.Options.InitialLogFileSize);
        }

        private void ReplaceCompressionPager(long initialSize)
        {
            Debug.Assert(Monitor.IsEntered(_writeLock), "ReplaceCompressionPager must be called under _writeLock");

            var wasAnonymous = _compressionPager.IsAnonymous;
            _compressionPager.Dispose();

            _forTestingPurposes?.OnReplaceCompressionPager_RightAfterDisposing?.Invoke();

            if (wasAnonymous)
                ReturnCompressionMemoryReservation();

            (Pager pager, Pager.State state) = CreateCompressionPager(initialSize);

            _compressionPagerState = state;
            Volatile.Write(ref _compressionPager, pager);

            if (_disposeRunner.DisposedRequested)
            {
                pager.Dispose();
                ReturnCompressionMemoryReservation();
            }
        }

        public void ZeroCompressionBuffer(ref Pager.PagerTransactionState txState)
        {
            var lockTaken = false;

            if (Monitor.IsEntered(_writeLock) == false)
                Monitor.Enter(_writeLock, ref lockTaken);

            try
            {
                var numberOfPagesToZero = Math.Min(_numberOfUsedCompressionBufferPagesSinceZeroing, _compressionPagerState.NumberOfAllocatedPages);
                var numberOfBytesToZero = numberOfPagesToZero * Constants.Storage.PageSize;
                
                _compressionPager.EnsureMapped(_compressionPagerState, ref txState, 0, checked((int)numberOfPagesToZero));
                var pagePointer = _compressionPager.MakeWritable(_compressionPagerState,
                 _compressionPager.AcquirePagePointer(_compressionPagerState, ref txState, 0)
             );
                Sodium.sodium_memzero(pagePointer, (UIntPtr)numberOfBytesToZero);
                _numberOfUsedCompressionBufferPagesSinceZeroing = 0;
            }
            finally
            {
                if (lockTaken)
                    Monitor.Exit(_writeLock);
            }
        }

        private bool ShouldReduceSizeOfCompressionPager(long maxSize, bool forceReduce)
        {
            var compressionBufferSize = _compressionPagerState.NumberOfAllocatedPages * Constants.Storage.PageSize;
            if (compressionBufferSize <= maxSize)
                return false;

            if (forceReduce)
                return true;

            if ((DateTime.UtcNow - _lastCompressionBufferReduceCheck).TotalMinutes < 5)
                return false;

            // prevent resize if we recently used at least half of the compression buffer
            var preventResize = _maxNumberOfPagesRequiredForCompressionBuffer > _compressionPagerState.NumberOfAllocatedPages / 2;

            _maxNumberOfPagesRequiredForCompressionBuffer = 0;
            _lastCompressionBufferReduceCheck = DateTime.UtcNow;
            return !preventResize;
        }

        public void TryReduceSizeOfCompressionBufferIfNeeded()
        {
            if (Monitor.TryEnter(_writeLock) == false)
                return;

            // if we can't get it, we are active, so it doesn't matter
            try
            {
                // called when the storage environment was idle
                ReduceSizeOfCompressionBufferIfNeeded(forceReduce: true);
            }
            finally
            {
                Monitor.Exit(_writeLock);
            }
        }

        private TestingStuff _forTestingPurposes;
        private CancellationTokenSource _rootJournalMergedCommitsCts;
        private readonly int _minimumSharedJournalsMergeCount;

        private readonly LinkedJournalsRecord _linkedJournalsRecord = new();
        private readonly JournalHeaderRecord _journalHeaderRecord = new();

        internal TestingStuff ForTestingPurposesOnly()
        {
            if (_forTestingPurposes != null)
                return _forTestingPurposes;

            return _forTestingPurposes = new TestingStuff(this);
        }

        internal sealed class TestingStuff(WriteAheadJournal journal)
        {
            internal Action OnReplaceCompressionPager_RightAfterDisposing;
            internal Action<ConcurrentQueue<WriteAheadJournal.JournalStateRecord>> OnWriteBuffersToJournal;

            internal int InFlightJournalWrites => journal._writePipeline.ForTestingPurposesOnly().InFlightCount;

            internal Action OnJournalDispose_BeforeTakingCompressionPagerWriteLock;

            internal Action OnJournalDispose_AfterDisposingCompressionPager;

            internal Pager.State CompressionPagerState => journal._compressionPagerState;
        }

        private void RejectCommitsToMerge() => SharedJournalState.SetCancel();

        internal static long EncodeFreePages(HashSet<long> freedPages, byte* dst, long availableDestinationBytes, ByteStringContext allocator)
        {
            var headerPtr = dst;
            var header = (FreePagesHeader*)headerPtr;
            var output = dst + sizeof(FreePagesHeader);

            var maxPtr = headerPtr + availableDestinationBytes;
            
            using var _ = allocator.Allocate(freedPages.Count * sizeof(long), out var pagesBuffer);

            var pages = (long*)pagesBuffer.Ptr;

            var index = 0;

            foreach (long freedPage in freedPages)
            {
                pages[index++] = freedPage;
            }
            
            Sort.Run(pages, freedPages.Count);

            const int maxEncodingSectionSize = 32 * Constants.Size.Kilobyte;

            using var encoder = new FastPForEncoder(allocator);

            var remainingCount = freedPages.Count;
            var processedCount = 0;

            var encodedSize = 0;

            var sectionSizes = new List<EncodedFreePagesSection>(1);

            while (remainingCount > 0)
            {
                var encodingSize = encoder.Encode(pages + processedCount, remainingCount);

                var toWrite = Math.Min(encodingSize, maxEncodingSectionSize);
                
                if (output + toWrite > maxPtr)
                    throw new InvalidOperationException($"Insufficient space to encode free pages. Required: {maxEncodingSectionSize} bytes, available: {maxPtr - output} bytes.");
                
                var (count, size) = encoder.Write(output, toWrite);

                if (count == 0)
                    throw new InvalidOperationException($"Encoder did not encode any free pages. Processed: {processedCount}, remaining: {remainingCount}.");
                
                if (size == 0)
                    throw new InvalidOperationException($"Encoder did not write any bytes. Processed: {processedCount}, remaining: {remainingCount}.");
                
                remainingCount -= count;
                processedCount += count;

                encodedSize += size;

                sectionSizes.Add(new EncodedFreePagesSection { Size = size });

                output += size;
            }

            if (processedCount != freedPages.Count)
            {
                throw new InvalidOperationException($"Expected to encode and write {freedPages.Count} freed pages, but wrote {processedCount} instead");
            }

            header->NumberOfPages = processedCount;
            header->EncodedSectionsSize = encodedSize;
            header->EncodedSectionsCount = sectionSizes.Count;

            EncodedFreePagesSection* sectionHeaderPtr = (EncodedFreePagesSection*)output;

            for (int i = 0; i < sectionSizes.Count; i++)
            {
                sectionHeaderPtr[i] = sectionSizes[i];

                output += sizeof(EncodedFreePagesSection);
            }

            return output - dst;
        }

    }
}
