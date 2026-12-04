using Sparrow;
using ZstdLib = Sparrow.Utils.ZstdLib;
using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using Sparrow.Compression;
using Sparrow.Server.Platform;
using Sparrow.Server.Utils;
using Voron.Exceptions;
using Voron.Impl.Paging;
using Constants = Voron.Global.Constants;
using System.Linq;
using Sparrow.Platform;
using Voron.Impl.FileHeaders;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.InteropServices;
using System.Text;
using Microsoft.Win32.SafeHandles;
using Sparrow.Logging;
using Sparrow.Server;
using Sparrow.Server.Logging;
using Voron.Logging;
using Voron.Util;
using Voron.Util.PFor;

namespace Voron.Impl.Journal
{
    public sealed unsafe class JournalReader
    {
        private readonly StorageEnvironment _environment;
        private readonly long _journalNumber;
        private readonly Pager _journalPager;
        private readonly Pager.State _journalPagerState;
        private readonly Pager _dataPager;
        private readonly Pager _recoveryPager;
        private readonly HashSet<long> _modifiedPages;
        private readonly JournalInfo _journalInfo;
        private readonly FileHeader _currentFileHeader;
        private readonly ByteStringContext _allocator;
        private long _readAt4Kb;
        private long _next4Kb;
        private readonly DiffApplier _diffApplier = new();
        private readonly long _journalPagerNumberOfAllocated4Kb;
        private readonly List<Pager.EncryptionBuffer> _encryptionBuffers;
        private TransactionHeader* _firstValidTransactionHeader = null;
        private readonly List<long> _pagesToRead = [];

        private long? _firstSkippedTx;
        private long? _lastSkippedTx;
        private long? _resyncedFromInvalid4KbPosition;
        private long? _resyncedToValid4KbPosition;
        private long? _unexplainedInvalid4KbPosition;

        public bool RequireHeaderUpdate { get; private set; }

        // An invalid region was found and valid data after it. We don't know which env used that, in the case of shared journals.
        // Each env will deal with it on its own, but we don't want to keep writing to this file, we'll need a new one.
        public bool BypassedInvalidRegion => _resyncedFromInvalid4KbPosition != null;

        public bool EndedAtPipeliningHole { get; private set; }

        public long Next4Kb => _next4Kb;

        public JournalReader(StorageEnvironment environment, long journalNumber, Pager journalPager, Pager.State journalPagerState, Pager dataPager, Pager recoveryPager,
            TransactionHeader* lastTxHeader, long lastTxId, ByteStringContext allocator) : this(environment, journalNumber, journalPager, journalPagerState, dataPager, recoveryPager, new HashSet<long>(),
            new JournalInfo { LastSyncedTransactionId = lastTxId }, new FileHeader { HeaderRevision = -1}, lastTxHeader, allocator)
        {
            // We create a completely new environment... 
            // The journal id should come from the first
            // real transaction that is being applies here

            if (environment.CurrentReadTransactionId == 1)
                JournalId = Guid.Empty;
        }

        public JournalReader(StorageEnvironment environment, long journalNumber, Pager journalPager, Pager.State journalPagerState, Pager dataPager, Pager recoveryPager,
            HashSet<long> modifiedPages, JournalInfo journalInfo, FileHeader currentFileHeader, TransactionHeader* previous, ByteStringContext allocator)
        {
            RequireHeaderUpdate = false;
            _environment = environment;
            _journalNumber = journalNumber;
            _journalPager = journalPager;
            _journalPagerState = journalPagerState;
            _dataPager = dataPager;
            _recoveryPager = recoveryPager;
            _modifiedPages = modifiedPages;
            _journalInfo = journalInfo;
            _currentFileHeader = currentFileHeader;
            _allocator = allocator;
            _readAt4Kb = 0;
            LastTransactionHeader = previous;
            _journalPagerNumberOfAllocated4Kb = _journalPagerState.TotalAllocatedSize / (4 * Constants.Size.Kilobyte);

            JournalId = environment.HeaderAccessor.MetadataAccessor.JournalId;

            if (journalPager.Options.Encryption.IsEnabled)
                _encryptionBuffers = new List<Pager.EncryptionBuffer>();
            _log = RavenLogManager.Instance.GetLoggerForVoron<StorageEnvironment>(_environment.Options, _journalPager.FileName);
        }

        public TransactionHeader* LastTransactionHeader { get; private set; }

        public bool ReadOneTransactionToDataFile(ref Pager.State dataPagerState, ref Pager.State recoveryPagerState, ref Pager.PagerTransactionState txState,
            SafeFileHandle fileHandle, StorageEnvironmentOptions options)
        {
            if (_readAt4Kb >= _journalPagerNumberOfAllocated4Kb)
                return false;

            if (TryReadAndValidateHeader(options, ref txState, out TransactionHeader* current) == false)
            {
                return false;
            }

            if (IsAlreadySyncTransaction(current->TransactionId))
            {
                SkipCurrentTransaction(current);
                return true;
            }

            var performDecompression = current->CompressedSize != -1;

            var transactionSizeIn4Kb = GetTransactionSizeIn4Kb(current);

            _readAt4Kb += transactionSizeIn4Kb;

            var numberOfPages = GetNumberOfPagesFor(current->UncompressedSize);
            _recoveryPager.EnsureContinuous(ref recoveryPagerState, 0, numberOfPages);
            _recoveryPager.EnsureMapped(recoveryPagerState, ref txState, 0, numberOfPages);
            var outputPage = _recoveryPager.MakeWritable(recoveryPagerState,
                _recoveryPager.AcquireRawPagePointer(recoveryPagerState, ref txState, 0)
            );
            Memory.Set(outputPage, 0, (long)numberOfPages * Constants.Storage.PageSize);

            TransactionHeaderPageInfo* pageInfoPtr;
            if (performDecompression)
            {
                try
                {
                    if ((current->TxMarker & TransactionMarker.ZstdCompressed) != 0)
                    {
                        ZstdLib.DecompressToBuffer((byte*)current + sizeof(TransactionHeader), current->CompressedSize, outputPage,
                            current->UncompressedSize);
                    }   
                    else
                    {
                        LZ4.Decode64LongBuffers((byte*)current + sizeof(TransactionHeader), current->CompressedSize, outputPage,
                            current->UncompressedSize, true);
                    }
                }
                catch (Exception e)
                {
                    options.InvokeRecoveryError(this, "Could not de-compress, invalid data", e);
                    RequireHeaderUpdate = true;

                    return false;
                }

                pageInfoPtr = (TransactionHeaderPageInfo*)outputPage;
            }
            else
            {
                Memory.Copy(outputPage, (byte*)current + sizeof(TransactionHeader), current->UncompressedSize);
                pageInfoPtr = (TransactionHeaderPageInfo*)outputPage;
            }

            long totalRead = sizeof(TransactionHeaderPageInfo) * current->PageCount;
            if (totalRead > current->UncompressedSize)
                throw new InvalidDataException($"Attempted to read position {totalRead} from transaction data while the transaction is size {current->UncompressedSize}");

            for (var i = 0; i < current->PageCount; i++)
            {
                if (pageInfoPtr[i].PageNumber > current->LastPageNumber)
                    throw new InvalidDataException(
                        $"Transaction {current->TransactionId} contains reference to page {pageInfoPtr[i].PageNumber} which is after the last allocated page {current->LastPageNumber}");
            }

            PrefetchPagesToPatch(dataPagerState, current, pageInfoPtr);

            long bufferSize = 0;
            byte* currentBuffer = null;
            try
            {
                for (var i = 0; i < current->PageCount; i++)
                {
                    if (totalRead > current->UncompressedSize)
                        throw new InvalidDataException(
                            $"Attempted to read position {totalRead} from transaction data while the transaction is size {current->UncompressedSize}");

                    Debug.Assert(_journalPagerState.Disposed == false);
                    Debug.Assert(performDecompression == false || recoveryPagerState.Disposed == false);

                    var numberOfPagesOnDestination = GetNumberOfPagesFor(pageInfoPtr[i].Size);
                    _dataPager.EnsureContinuous(ref dataPagerState, pageInfoPtr[i].PageNumber, numberOfPagesOnDestination);

                    var pageNumber = *(long*)(outputPage + totalRead);
                    if (pageInfoPtr[i].PageNumber != pageNumber)
                        throw new InvalidDataException($"Expected a diff for page {pageInfoPtr[i].PageNumber} but got one for {pageNumber}");
                    totalRead += sizeof(long);

                    _modifiedPages.Add(pageNumber);

                    for (var j = 1; j < numberOfPagesOnDestination; j++)
                    {
                        _modifiedPages.Remove(pageNumber + j);
                    }

                    long pageSize = (long)numberOfPagesOnDestination * Constants.Storage.PageSize;
                    if (pageSize > bufferSize)
                    {
                        currentBuffer = (byte*)NativeMemory.Realloc(currentBuffer, (nuint)pageSize);
                        bufferSize = pageSize;
                    }

                    if (pageInfoPtr[i].DiffSize == 0)
                    {
                        if (pageInfoPtr[i].Size == 0)
                        {
                            // diff contained no changes
                            continue;
                        }

                        var journalPagePtr = outputPage + totalRead;

                        if (options.Encryption.IsEnabled == false)
                        {
                            var pageHeader = (PageHeader*)journalPagePtr;
                            var checksum = StorageEnvironment.CalculatePageChecksum((byte*)pageHeader, pageNumber, out var expectedChecksum);
                            if (checksum != expectedChecksum)
                                ThrowInvalidChecksumOnPageFromJournal(pageNumber, current, expectedChecksum, checksum, pageHeader);
                        }

                        Memory.Copy(currentBuffer, journalPagePtr, pageInfoPtr[i].Size);

                        totalRead += pageInfoPtr[i].Size;
                    }
                    else
                    {
                        if (pageInfoPtr[i].IsNewDiff)
                            Memory.Set(currentBuffer, 0, pageSize); // we start from zero
                        else
                            ReadPageFromFile(fileHandle, currentBuffer, pageSize, pageNumber);
                        _diffApplier.Destination = currentBuffer;
                        _diffApplier.Diff = outputPage + totalRead;
                        _diffApplier.Size = pageInfoPtr[i].Size;
                        _diffApplier.DiffSize = pageInfoPtr[i].DiffSize;
                        _diffApplier.Apply();
                        totalRead += pageInfoPtr[i].DiffSize;
                    }

                    if (options.Encryption.IsEnabled)
                    {
                        Pager.Crypto.EncryptPage(options.Encryption.MasterKey, (PageHeader*)currentBuffer);

                    }

                    WritePageToFile(fileHandle, currentBuffer, pageSize, pageNumber);
                }
            }
            finally
            {
                NativeMemory.Free(currentBuffer);
            }

            if ((current->Flags & TransactionPersistenceModeFlags.HasFreePages) == TransactionPersistenceModeFlags.HasFreePages)
            {
                var freePages = ReadEncodedFreePage(outputPage + totalRead, current->UncompressedSize - totalRead, _allocator);

                foreach (var freedPage in freePages)
                {
                    _modifiedPages.Remove(freedPage);
                }
            }
            
            LastTransactionHeader = current;

            DiscardProcessedTransactionPages(transactionSizeIn4Kb);

            return true;
        }

        internal static List<long> ReadEncodedFreePage(byte* src, long numberOfBytesAvailableToRead, ByteStringContext allocator)
        {
            var readPtr = src;

            var headerPtr = readPtr;

            var header = *(FreePagesHeader*)headerPtr;
            var sectionHeadersSize = header.EncodedSectionsCount * sizeof(EncodedFreePagesSection);
            
            var freePagesSpaceToRead = sizeof(FreePagesHeader) + header.EncodedSectionsSize + sectionHeadersSize;

            if (freePagesSpaceToRead > numberOfBytesAvailableToRead)
            {
                throw new InvalidDataException(
                    $"Attempted to read free pages requiring {freePagesSpaceToRead} bytes while only {numberOfBytesAvailableToRead} bytes are left to read in transaction data");
            }
            
            var sectionHeaders = (EncodedFreePagesSection*)(headerPtr + sizeof(FreePagesHeader) + header.EncodedSectionsSize);

            readPtr += sizeof(FreePagesHeader);
            
            var result = new List<long>(header.NumberOfPages);
            
            var readBatchSize = 256;
            
            using var _ = allocator.Allocate(readBatchSize * sizeof(long), out var buffer);
                
            long* freePages = (long*)buffer.Ptr;

            var totalCount = 0;
            
            for (int i = 0; i < header.EncodedSectionsCount; i++)
            {
                var sectionSize = sectionHeaders[i].Size;
                
                var numberOfEncodedBytesLeftToRead = numberOfBytesAvailableToRead - (readPtr - src) - sectionHeadersSize;
                
                if (sectionSize < 0 || sectionSize > numberOfEncodedBytesLeftToRead)
                {
                    throw new InvalidDataException(
                        $"Invalid section size {sectionSize} at section {i}. Available space: {numberOfEncodedBytesLeftToRead} bytes");
                }
                
                using var reader = new FastPForBufferedReader(allocator);

                reader.Init(readPtr, sectionSize);
                
                while (true)
                {
                    var readCount = reader.Fill(freePages, readBatchSize);
                        
                    if (readCount == 0)
                        break;

                    totalCount += readCount;
                    
                    for (int j = 0; j < readCount; j++)
                    {
                        var freedPage = freePages[j];
                    
                        result.Add(freedPage);
                    }
                }
                
                readPtr += sectionSize;
            }
            
            if (header.NumberOfPages != totalCount)
                throw new InvalidDataException($"Expected {header.NumberOfPages} free pages but read {totalCount}");

            return result;
        }

        private static void WritePageToFile(SafeFileHandle fileHandle, byte* currentBuffer, long pageSize, long pageNumber)
        {
            while (pageSize > 0)
            {
                int sizeToWrite = (int)Math.Min(pageSize, int.MaxValue);
                RandomAccess.Write(fileHandle, new Span<byte>(currentBuffer, sizeToWrite), pageNumber * Constants.Storage.PageSize);
                pageSize -= sizeToWrite;
                currentBuffer += sizeToWrite;
            }
        }

        private static void ReadPageFromFile(SafeFileHandle fileHandle, byte* currentBuffer, long pageSize, long pageNumber)
        {
            while (pageSize > 0)
            {
                int size = (int)Math.Min(pageSize, int.MaxValue);
                RandomAccess.Read(fileHandle, new Span<byte>(currentBuffer, size), pageNumber * Constants.Storage.PageSize);
                pageSize -= size;
                currentBuffer += size;
            }

        }

        private void PrefetchPagesToPatch(Pager.State dataPagerState, TransactionHeader* current, TransactionHeaderPageInfo* pageInfoPtr)
        {
            _pagesToRead.Clear();
            for (var i = 0; i < current->PageCount; i++)
            {
                if (pageInfoPtr[i].IsNewDiff ||     // new page
                    pageInfoPtr[i].DiffSize == 0)   // we overwrite it fully
                    continue;

                var numberOfPages = GetNumberOfPagesFor(pageInfoPtr[i].Size);
                for (var j = 0; j < numberOfPages; j++)
                    _pagesToRead.Add(pageInfoPtr[i].PageNumber + j);
            }

            if (_pagesToRead.Count == 0)
                return;

            _pagesToRead.Sort(); // adjacent pages go out as a single read
            _dataPager.MaybePrefetchMemory(dataPagerState, _pagesToRead.GetEnumerator());
        }

        private void SkipCurrentTransaction(TransactionHeader* current)
        {
            var transactionSizeIn4Kb = GetTransactionSizeIn4Kb(current);

            _readAt4Kb += transactionSizeIn4Kb;

            if (LastTransactionHeader == null || LastTransactionHeader->TransactionId < current->TransactionId) // precaution
            {
                if (current->TransactionId > _journalInfo.LastSyncedTransactionId)
                    LastTransactionHeader = current;
            }

            if (_firstSkippedTx == null)
                _firstSkippedTx = current->TransactionId;
            else
                _lastSkippedTx = current->TransactionId;

            DiscardProcessedTransactionPages(transactionSizeIn4Kb);
        }

        // Release each processed transaction's fully-contained pages via madvise(MADV_DONTNEED) (DiscardPages)
        // to keep the resident set bounded while many databases do the startup recovery
        private void DiscardProcessedTransactionPages(long transactionSizeIn4Kb)
        {
            const long fourKb = 4L * Constants.Size.Kilobyte;
            var txStartOffset = (_readAt4Kb - transactionSizeIn4Kb) * fourKb;
            var txEndOffset = _readAt4Kb * fourKb; // exclusive

            var firstFullPage = (txStartOffset + Constants.Storage.PageSize - 1) / Constants.Storage.PageSize;
            var lastFullPageExclusive = txEndOffset / Constants.Storage.PageSize;
            if (lastFullPageExclusive <= firstFullPage)
                return;

            _journalPager.DiscardPages(_journalPagerState, firstFullPage, lastFullPageExclusive - firstFullPage);
        }

        private bool IsAlreadySyncTransaction(long transactionId)
        {
            return _journalInfo.LastSyncedTransactionId != -1 && transactionId <= _journalInfo.LastSyncedTransactionId;
        }

        private static long GetTransactionSizeIn4Kb(TransactionHeader* current)
        {
            var size = current->CompressedSize != -1 ? current->CompressedSize : current->UncompressedSize;

            var transactionSizeIn4Kb =
                (size + sizeof(TransactionHeader)) / (4 * Constants.Size.Kilobyte) +
                ((size + sizeof(TransactionHeader)) % (4 * Constants.Size.Kilobyte) == 0 ? 0 : 1);
            return transactionSizeIn4Kb;
        }

        [DoesNotReturn]
        private void ThrowInvalidChecksumOnPageFromJournal(long pageNumber, TransactionHeader* current, ulong expectedChecksum, ulong checksum, PageHeader* pageHeader)
        {
            var message =
                $"Invalid checksum for page {pageNumber} in transaction {current->TransactionId}, journal file {_journalPager} might be corrupted, expected hash to be {expectedChecksum} but was {checksum}." +
                $"Data from journal has not been applied to data file {_dataPager} yet. ";

            message += $"Page flags: {pageHeader->Flags}. ";

            if ((pageHeader->Flags & PageFlags.Overflow) == PageFlags.Overflow)
                message += $"Overflow size: {pageHeader->OverflowSize}. ";


            throw new InvalidDataException(message);
        }

        public List<TransactionHeader> RecoverAndValidate(ref Pager.State dataPagerState, ref Pager.State recoveryPagerState, ref Pager.PagerTransactionState txState,
            StorageEnvironmentOptions options)
        {
            var transactionHeaders = new List<TransactionHeader>();
            var rc = Pal.rvn_pager_get_file_handle(dataPagerState.Handle, out var fileHandle, out int errorCode);
            if (rc != PalFlags.FailCodes.Success)
                PalHelper.ThrowLastError(rc, errorCode, "Failed to get a file handle to " + _dataPager.FileName);
            using var _ = fileHandle;
            while (ReadOneTransactionToDataFile(ref dataPagerState, ref recoveryPagerState, ref txState, fileHandle, options))
            {
                Debug.Assert(transactionHeaders.Count == 0 || LastTransactionHeader->TransactionId > transactionHeaders.Last().TransactionId, 
                    $"LastTransactionHeader->TransactionId: {LastTransactionHeader->TransactionId}, transactionHeaders.Last().TransactionId: {transactionHeaders.Last().TransactionId}");

                if (LastTransactionHeader != null)
                {
                    // on-disk header carries JournalId XORed with the incarnation guid - the in-memory uses the plain environment id
                    var copy = *LastTransactionHeader;
                    copy.JournalId = copy.JournalId.Xor(Incarnation);
                    transactionHeaders.Add(copy);
                }
            }

            ZeroRecoveryBufferIfNeeded(recoveryPagerState, ref txState, options);

            return transactionHeaders;
        }

        public void ZeroRecoveryBufferIfNeeded(Pager.State recoveryPagerState, ref Pager.PagerTransactionState txState, StorageEnvironmentOptions options)
        {
            if (options.Encryption.IsEnabled == false)
                return;
            var recoveryBufferSize = recoveryPagerState.NumberOfAllocatedPages * Constants.Storage.PageSize;
            _recoveryPager.EnsureMapped(recoveryPagerState, ref txState, 0, checked((int)recoveryPagerState.NumberOfAllocatedPages));
            var pagePointer = _recoveryPager.MakeWritable(recoveryPagerState, 
                _recoveryPager.AcquireRawPagePointer(recoveryPagerState, ref txState, 0)
            );
            Sodium.sodium_memzero(pagePointer, (UIntPtr)recoveryBufferSize);
        }

        private void DecryptTransaction(byte* page, StorageEnvironmentOptions options)
        {
            var txHeader = (TransactionHeader*)page;
            var num = txHeader->TransactionId;

            if ((txHeader->Flags & TransactionPersistenceModeFlags.Encrypted) != TransactionPersistenceModeFlags.Encrypted)
                throw new InvalidOperationException($"Unable to decrypt transaction {num}, not encrypted");

            var subKeyLen = Sodium.crypto_aead_xchacha20poly1305_ietf_keybytes();
            var subKey = stackalloc byte[(int)subKeyLen];
            fixed (byte* mk = options.Encryption.MasterKey)
            fixed (byte* ctx = WriteAheadJournal.Context)
            {
                if (Sodium.crypto_kdf_derive_from_key(subKey, subKeyLen, (ulong)num, ctx, mk) != 0)
                    throw new InvalidOperationException("Unable to generate derived key");
            }

            var size = txHeader->CompressedSize != -1 ? txHeader->CompressedSize : txHeader->UncompressedSize;

            var rc = Sodium.crypto_aead_xchacha20poly1305_ietf_decrypt_detached(
                page + TransactionHeader.SizeOf,
                null,
                page + TransactionHeader.SizeOf,
                (ulong)size,
                page + TransactionHeader.MacOffset,
                page,
                (ulong)(TransactionHeader.SizeOf - TransactionHeader.NonceOffset),
                page + TransactionHeader.NonceOffset,
                subKey
            );

            if (rc != 0)
                throw new InvalidOperationException($"Unable to decrypt transaction {num}, rc={rc}");
        }
        
        private bool TryValidateTransaction(StorageEnvironmentOptions options, ref Pager.PagerTransactionState txState, out TransactionHeader* current)
        {
            const int pageTo4KbRatio = Constants.Storage.PageSize / (4 * Constants.Size.Kilobyte);
            var pageNumber = _readAt4Kb / pageTo4KbRatio;
            var positionInsidePage = (_readAt4Kb % pageTo4KbRatio) * (4 * Constants.Size.Kilobyte);

            current = (TransactionHeader*)(_journalPager.AcquirePagePointer(_journalPagerState, ref txState, pageNumber) + positionInsidePage);
            if (current->HeaderMarker != Constants.TransactionHeaderMarker)
                return false;

            if ((current->Flags & TransactionPersistenceModeFlags.JournalHeaderRecord) != 0 &&
                (_readAt4Kb != 0 || IsWellFormedJournalHeaderRecord(current) == false))
            {
                return false; // a *valid* journal header record can only be at the beginning of the journal file
            }

            long actualTransactionSize = sizeof(TransactionHeader) + 
                              (current->CompressedSize != -1 ? current->CompressedSize : current->UncompressedSize);
          
            if (_readAt4Kb * (4*Constants.Size.Kilobyte) + actualTransactionSize > _journalPagerState.TotalAllocatedSize)
                return false;

            // Note that journals are measured in units of 4KB while Voron pages are 8KB.
            // So we may read "half a page", that is fine, since the OS is always 4KB pages
            // and we explicitly checked the size above
            var requiredPages = GetNumberOfPagesFor(positionInsidePage + actualTransactionSize);
            _journalPager.EnsureMapped(_journalPagerState, ref txState, pageNumber, requiredPages);

            var pageHeader = _journalPager.AcquirePagePointer(_journalPagerState, ref txState, pageNumber)
                             + positionInsidePage;

            current = (TransactionHeader*)pageHeader;
            if (options.Encryption.IsEnabled is false)
            {
                if ((current->Flags & TransactionPersistenceModeFlags.Encrypted) == TransactionPersistenceModeFlags.Encrypted)
                    throw new InvalidOperationException(
                        "Encountered an encrypted transaction when opening a non encrypted storage. Did you forget to provide the encryption key?");

                if (ValidatePagesHash(options, current))
                    return true;

                if (CanIgnoreIntegrityErrorOfEntry(current, options))
                {
                    options.InvokeIntegrityErrorOfAlreadySyncedData(this,
                        $"Invalid hash of data of first transaction which has been already synced (tx id: {current->TransactionId}, last synced tx: {_journalInfo.LastSyncedTransactionId}, journal: {_journalNumber}). " +
                        "Safely continuing the startup recovery process.", null);

                    return true;
                }
                return false;
            }

            // Hash of an encrypted entry is just the tag, and a stale entry would still decrypt
            if (current->Hash != TransactionHeader.IncarnationTag(Incarnation) && MayBeOwnTransaction(current) == false)
                return false;

            // We use temp buffers to hold the transaction before decrypting, and release the buffers afterwards.
            var pagesSize = current->CompressedSize != -1 ? current->CompressedSize : current->UncompressedSize;
            var sizeIn4Kbs = (4 * Constants.Size.Kilobyte) * GetNumberOf4KbFor(sizeof(TransactionHeader) + pagesSize);

            var ptr = PlatformSpecific.NativeMemory.Allocate4KbAlignedMemory(sizeIn4Kbs, out var thread);
            var buffer = new Pager.EncryptionBuffer(options.Encryption.EncryptionBuffersPool, thread, ptr, sizeIn4Kbs);

            _encryptionBuffers.Add(buffer);
            Memory.Copy(buffer.Pointer, (byte*)current, sizeIn4Kbs);
            current = (TransactionHeader*)buffer.Pointer;

            try
            {
                DecryptTransaction((byte*)current, options);
                return true;
            }
            catch (InvalidOperationException ex)
            {
                if (CanIgnoreIntegrityErrorOfEntry(current, options))
                {
                    options.InvokeIntegrityErrorOfAlreadySyncedData(this,
                        $"Unable to decrypt data of transaction which has been already synced (tx id: {current->TransactionId}, last synced tx: {_journalInfo.LastSyncedTransactionId}, journal: {_journalNumber}). " +
                        "Safely continuing the startup recovery process.",
                        ex);

                    return true;
                }

                if (MayBeOwnTransaction(current) == false)
                    return false; // another environment reports its own corruption

                RequireHeaderUpdate = true;
                options.InvokeRecoveryError(this, $"Could not decrypt transaction {current->TransactionId}. It could be not committed", ex);

                return false;
            }
        }

        private void VerifyTransactionSequence(StorageEnvironmentOptions options, TransactionHeader* current)
        {
            long lastTxId;

            if (LastTransactionHeader != null)
            {
                lastTxId = LastTransactionHeader->TransactionId;
            }
            else
            {
                // this is first transaction being processed in the recovery process

                if (_journalInfo.LastSyncedTransactionId == -1 || current->TransactionId <= _journalInfo.LastSyncedTransactionId)
                {
                    if (_resyncedFromInvalid4KbPosition != null && _journalInfo.LastSyncedTransactionId == -1 && current->TransactionId != 1)
                    {
                        // nothing was synced and nothing was read yet, so this transaction not being the very first
                        // one means the bypassed invalid region could have held the beginning of our transaction chain
                        throw new InvalidJournalException(
                            $"Transaction {current->TransactionId} (which has a valid hash) is the first transaction of this environment found in journal {_journalPager.FileName}, " +
                            $"but the recovery has resumed past an invalid transaction at position {_resyncedFromInvalid4KbPosition * 4 * Constants.Size.Kilobyte} and this environment has nothing synced - " +
                            $"the invalid region could have contained its earlier transactions. Debug details - file header {_currentFileHeader}", _journalInfo);
                    }

                    AssertValidLastPageNumber(current);

                    if (_firstValidTransactionHeader == null)
                        _firstValidTransactionHeader = current;

                    return;
                }

                lastTxId = _journalInfo.LastSyncedTransactionId;
            }
            
            var txIdDiff = current->TransactionId - lastTxId;

            if (current->TransactionId != 1)
            {
                if (txIdDiff != 1)
                {
                    if (CanIgnoreDataIntegrityErrorBecauseTxWasSynced(current->TransactionId -1 , options))
                    {
                        // when running in ignore data integrity errors mode then we could skip corrupted but already sync data
                        // so it's expected in this case that txIdDiff > 1, let it continue to work then
                        options.InvokeIntegrityErrorOfAlreadySyncedData(this,
                            $"Encountered integrity error of transaction data which has been already synced (tx id: {current->TransactionId}, last synced tx: {_journalInfo.LastSyncedTransactionId}, journal: {_journalNumber}). Tx diff is: {txIdDiff}. " +
                            $"Safely continuing the startup recovery process. Debug details - file header {_currentFileHeader}", null);

                        return;
                    }

                    if (LastTransactionHeader != null)
                    {
                        throw new InvalidJournalException(
                            $"Transaction has valid(!) hash with invalid transaction id {current->TransactionId}, the last valid transaction id is {LastTransactionHeader->TransactionId}. Tx diff is: {txIdDiff}{AddSkipTxInfoDetails()}{AddResyncInfoDetails()}." +
                            $" Journal file {_journalPager.FileName} might be corrupted or some journals are missing. Debug details - file header {_currentFileHeader}",
                            _journalInfo);
                    }

                    throw new InvalidJournalException(
                        $"The last synced transaction id was {_journalInfo.LastSyncedTransactionId} (in journal: {_journalInfo.LastSyncedJournal}) but the first transaction being read in the recovery process is {current->TransactionId} in journal {_journalPager.FileName} (transaction has valid hash). Tx diff is: {txIdDiff}{AddSkipTxInfoDetails()}{AddResyncInfoDetails()}. " +
                        $"Some journals might be missing. Debug details - file header {_currentFileHeader}", _journalInfo);
                }

            }
            
            AssertValidLastPageNumber(current);

            if (_firstValidTransactionHeader == null)
                _firstValidTransactionHeader = current;

            return;

            void AssertValidLastPageNumber(TransactionHeader* transactionHeader)
            {
                if (transactionHeader->LastPageNumber <= 0)
                {
                    if (CanIgnoreDataIntegrityErrorBecauseTxWasSynced(transactionHeader->TransactionId, options))
                    {
                        options.InvokeIntegrityErrorOfAlreadySyncedData(this,
                            $"Invalid last page number ({transactionHeader->LastPageNumber}) in the header of transaction which has been already synced (tx id: {transactionHeader->TransactionId}, last synced tx: {_journalInfo.LastSyncedTransactionId}, journal: {_journalNumber}). " +
                            $"Safely continuing the startup recovery process. Debug details - file header {_currentFileHeader}", null);
                    }
                    else
                    {
                        throw new InvalidDataException(
                            $"Last page number after committed transaction must be greater than 0. Debug details - file header {_currentFileHeader}");
                    }
                }
            }
        }

        public readonly HashSet<Guid> RecoveredJournalIds = [];
        
        private bool TryReadAndValidateHeader(StorageEnvironmentOptions options, ref Pager.PagerTransactionState txState, out TransactionHeader* current)
        {
            for (; _readAt4Kb < _journalPagerNumberOfAllocated4Kb; _readAt4Kb++)
            {
                if (TryValidateTransaction(options, ref txState, out current) is false)
                {
                    Debug.Assert(current != null, "current != null");

                    long invalidAt4Kb = _readAt4Kb;
                    if (TryFindNextValidTransaction(options, ref txState))
                    {
                        // resume from the next transaction that fully validates - the regular routing and
                        // the transaction sequence verification decide what to do with it. If the invalid
                        // region destroyed a transaction of THIS environment, the sequence check detects
                        // the gap and fails the recovery; corruption of another environment's transaction
                        // in a shared journal does not fail ours
                        RequireHeaderUpdate = false;
                        _readAt4Kb--;
                        continue;
                    }

                    // Unreadable header record makes the whole journal look empty. An entry in slot 1 means it was not.
                    // Earlier journals are caught by the sequence check of the next one.
                    if (invalidAt4Kb == 0 && _journalPagerNumberOfAllocated4Kb > 1)
                    {
                        byte* firstPage = _journalPager.AcquirePagePointer(_journalPagerState, ref txState, 0);
                        TransactionHeader* firstEntryAfterHeaderRecord = (TransactionHeader*)(firstPage + 4 * Constants.Size.Kilobyte);

                        if (firstEntryAfterHeaderRecord->HeaderMarker == Constants.TransactionHeaderMarker && options.JournalExists(_journalNumber + 1) == false)
                        {
                            UnreadableHeaderRecordDetails = $"Journal {_journalPager.FileName} has an unreadable header record, so none of its transactions can be replayed.";
                            RequireHeaderUpdate = true;
                            options.InvokeRecoveryError(this, UnreadableHeaderRecordDetails, null);
                        }
                    }

                    // no valid transaction until the end of the file - the regular torn-tail handling
                    return false;
                }

                if ((current->Flags & TransactionPersistenceModeFlags.JournalHeaderRecord) != 0)
                {
                    Debug.Assert(_readAt4Kb == 0, "Journal header record can only be at the beginning of the file (verified in TryValidateTransaction)");
                    Incarnation = *(Guid*)((byte*)current + sizeof(TransactionHeader));

                    _next4Kb = _readAt4Kb + GetTransactionSizeIn4Kb(current);
                    _readAt4Kb += GetTransactionSizeIn4Kb(current) - 1;
                    continue;
                }

                // entries are written with their JournalId XORed by the incarnation of the file,
                // entries of a previous life of a recycled file decode to a foreign id
                var effectiveJournalId = current->JournalId.Xor(Incarnation);

                RecoveredJournalIds.Add(effectiveJournalId);

                _next4Kb = _readAt4Kb + GetTransactionSizeIn4Kb(current);

                if (JournalId == Guid.Empty)
                {
                    JournalId = effectiveJournalId;
                }

                if ((current->Flags & TransactionPersistenceModeFlags.LinkedJournalsRecord) != 0 &&
                    effectiveJournalId == WriteAheadJournal.LinkedJournalsRecord.LinkedJournalId &&
                    _environment.Options.RootJournal is null) // this only applies to the _root_, not to branches
                {
                    ProcessLinkedJournalsRecord(current);
                    _readAt4Kb += GetTransactionSizeIn4Kb(current) - 1;
                    continue;
                }

                if ((effectiveJournalId == JournalId) is false &&
                    effectiveJournalId != Guid.Empty) // this may be legacy
                {
                    // not our env (or a stale entry of a previous incarnation), skip processing it
                    _readAt4Kb += GetTransactionSizeIn4Kb(current) - 1;
                    continue;
                }

                if (Legacy_IsOldTransactionFromRecycledJournal(current, effectiveJournalId))
                {
                    _readAt4Kb += GetTransactionSizeIn4Kb(current) - 1;
                    continue;
                }

                // transaction belongs to this environment - it either carries our JournalId or it has none
                // at all, meaning a pre-8.0 (legacy) transaction

                if (_unexplainedInvalid4KbPosition is { } holeAt4Kb && IsGapInOurTransactions(current, out var firstMissingTxId))
                {
                    AssertNoDurableTransactionOfOursAfterHole(options, ref txState, holeAt4Kb, firstMissingTxId);

                    if (_log.IsInfoEnabled)
                    {
                        _log.Info(
                            $"Journal {_journalPager.FileName} has no transaction {firstMissingTxId} at position " +
                            $"{holeAt4Kb * 4 * Constants.Size.Kilobyte}, while transaction {current->TransactionId} ahead of it is valid and states that only transactions up to " +
                            $"{current->LastDurableTxIdAtSubmit} were durable when it was submitted. This is an in-flight journal write lost to a crash - " +
                            "recovery ends before the hole and discards everything after it.");
                    }

                    EndedAtPipeliningHole = true;
                    _next4Kb = holeAt4Kb;
                    current = null;
                    return false;
                }

                VerifyTransactionSequence(options, current);

                _unexplainedInvalid4KbPosition = null;

                LastTransactionHeader = current;
                return true;
            }

            current = null;
            return false;
        }

        private bool IsGapInOurTransactions(TransactionHeader* current, out long firstMissingTxId)
        {
            var lastReadTxId = LastTransactionHeader != null
                ? LastTransactionHeader->TransactionId
                : _journalInfo.LastSyncedTransactionId;

            firstMissingTxId = lastReadTxId + 1;

            return lastReadTxId != -1 &&
                   current->TransactionId > firstMissingTxId &&
                   firstMissingTxId > _journalInfo.LastSyncedTransactionId;
        }

        // Pipelined journal writes can complete out of order, so a crash can leave a later transaction on disk without an earlier one:
        //
        //     ... | N-1 | <invalid> | N+1 | N+2 | ...
        //                 hole at N
        //
        // Every header records W (LastDurableTxIdAtSubmit), the last durable transaction when its write was submitted. Transactions
        // become durable in order, and a commit is acknowledged only once it is durable. So for a transaction of ours after the hole:
        //
        //     W <  N   N was still in flight when this one was submitted. Neither of them was acknowledged, so ending the
        //              replay at N-1 loses nothing that we acknowledged.
        //     W >= N   N was already durable, and so acknowledged, when this one was submitted. N is lost - hard error.
        //     W == 0   nothing was recorded, so we cannot prove that N was not acknowledged - hard error.
        //
        // Every transaction of ours after the hole must pass, not just the first one:
        //
        //     ... | N-1 | <invalid> | N+1 (W=N-1) | N+2 (W=N-1) | N+3 (W=N+1) |
        //                           |- in flight with N, fine --| N was durable, hard error
        //
        // With at most MaxSupportedConcurrentJournalWrites writes in flight, a real hole has only a few of our transactions after it.
        private void AssertNoDurableTransactionOfOursAfterHole(StorageEnvironmentOptions options, ref Pager.PagerTransactionState txState, long holeAt4Kb, long firstMissingTxId)
        {
            using var _ = options.DisableOnRecoveryErrorHandler();
            using var __ = options.DisableOnIntegrityErrorOfAlreadySyncedDataHandler();

            var readAt4Kb = _readAt4Kb;
            var requireHeaderUpdate = RequireHeaderUpdate;
            try
            {
                while (_readAt4Kb < _journalPagerNumberOfAllocated4Kb)
                {
                    if (TryValidateTransaction(options, ref txState, out TransactionHeader* tx) == false)
                    {
                        _readAt4Kb++;
                        continue;
                    }

                    // a legacy (pre-8.0) transaction has an empty JournalId and a zero delta - those bytes were never written
                    var effectiveJournalId = tx->JournalId.Xor(Incarnation);
                    if ((tx->Flags & (TransactionPersistenceModeFlags.JournalHeaderRecord | TransactionPersistenceModeFlags.LinkedJournalsRecord)) == 0 &&
                        (effectiveJournalId == JournalId || effectiveJournalId == Guid.Empty) &&
                        (tx->DurableTxIdDeltaAtSubmit == 0 || tx->LastDurableTxIdAtSubmit >= firstMissingTxId))
                    {
                        throw new InvalidJournalException(
                            $"Journal {_journalPager.FileName} has no transaction {firstMissingTxId} at position {holeAt4Kb * 4 * Constants.Size.Kilobyte}, and transaction {tx->TransactionId} " +
                            (tx->DurableTxIdDeltaAtSubmit == 0
                                ? "after it does not record which transactions were durable when it was submitted, so we cannot tell whether the missing one was acknowledged."
                                : $"after it states that transactions up to {tx->LastDurableTxIdAtSubmit} were durable when it was submitted, so the missing transaction was acknowledged and is lost.") +
                            $" Debug details - file header {_currentFileHeader}", _journalInfo);
                    }

                    _readAt4Kb += GetTransactionSizeIn4Kb(tx);
                }
            }
            finally
            {
                _readAt4Kb = readAt4Kb;
                RequireHeaderUpdate = requireHeaderUpdate;
            }
        }

        // Scans the whole journal for a valid transaction of ours with an id above the given one, without applying anything
        internal (long TransactionId, long LastDurableTxIdAtSubmit)? FindTransactionOfOursAbove(StorageEnvironmentOptions options, ref Pager.PagerTransactionState txState, long transactionId)
        {
            using var _ = options.DisableOnRecoveryErrorHandler();
            using var __ = options.DisableOnIntegrityErrorOfAlreadySyncedDataHandler();

            for (_readAt4Kb = 0; _readAt4Kb < _journalPagerNumberOfAllocated4Kb;)
            {
                if (TryValidateTransaction(options, ref txState, out TransactionHeader* current) == false)
                {
                    _readAt4Kb++;
                    continue;
                }

                if ((current->Flags & TransactionPersistenceModeFlags.JournalHeaderRecord) != 0)
                {
                    Incarnation = *(Guid*)((byte*)current + sizeof(TransactionHeader));
                }
                else if ((current->Flags & TransactionPersistenceModeFlags.LinkedJournalsRecord) == 0 &&
                         current->TransactionId > transactionId &&
                         MayBeOwnTransaction(current))
                {
                    return (current->TransactionId, current->DurableTxIdDeltaAtSubmit == 0 ? -1 : current->LastDurableTxIdAtSubmit);
                }

                _readAt4Kb += GetTransactionSizeIn4Kb(current);
            }

            return null;
        }

        public string UnreadableHeaderRecordDetails { get; private set; }

        private static bool IsWellFormedJournalHeaderRecord(TransactionHeader* current)
        {
            return current->TransactionId == WriteAheadJournal.JournalHeaderRecord.TransactionIdMarker &&
                   current->CompressedSize == -1 &&
                   current->UncompressedSize >= sizeof(Guid);
        }

        private void ProcessLinkedJournalsRecord(TransactionHeader* current)
        {
            if (current->TransactionId != WriteAheadJournal.LinkedJournalsRecord.TransactionIdMarker)
            {
                throw new InvalidOperationException(
                    $"LinkedJournal record was expected to have proper TransactionId marker ({WriteAheadJournal.LinkedJournalsRecord.TransactionIdMarker}) " +
                    $"but was: {current->TransactionId}, file corruption?");
            }

            ReadOnlySpan<byte> buffer = new(current + 1, checked((int)current->UncompressedSize));
            int numberOfLinks = current->PageCount;
            for (int i = 0; i < numberOfLinks; i++)
            {
                var journalId = new Guid(buffer[..sizeof(Guid)]);
                buffer = buffer[sizeof(Guid)..];

                var nextSep = buffer.IndexOf((byte)0);
                if (nextSep == -1)
                    throw new InvalidOperationException("Unable to find null terminator for the linked journal path, got: " + Encoding.UTF8.GetString(buffer));
                
                var link = buffer[..nextSep];
                buffer = buffer[(nextSep + 1)..];
                var relativePath = Encoding.UTF8.GetString(link);
                string dest = Path.GetFullPath(relativePath, _journalPager.FileName);
                var dirInfo = new DirectoryInfo(dest);
                
                var basePath = dirInfo.Parent?.Parent?.FullName;
                if (basePath == null)
                    continue;

                if (_environment.Options.TryGetJournalId(basePath, out var envJournalId) == false)
                    continue;

                if (envJournalId != journalId)
                    continue;

                var rc = Pal.rvn_ensure_hard_link_non_durable(_journalPager.FileName, dest, out var errorCode);
                if (rc == PalFlags.FailCodes.Success)
                    continue;

                // error handling here is complex, because we need to account for users manually removing / copying / moving the
                // branch directory directly. That may break the existing links, but we cannot assume much about this. So we'll
                // be optimistic about it and move on. This code is only meant to apply if we had a machine level failures and need
                // to re-wire the hard links that may have been dropped because it is too expensive to make them durable at the
                // link creation time

                // Destination exists as a separate inode: source folder was copied without preserving hard links.
                // The destination already holds valid branch journal content; skip silently to avoid spamming on every recovery.
                if (File.Exists(dest))
                    continue;

                if (_log.IsWarnEnabled is false)
                    continue;

                var msg = PalHelper.CreateErrorMessage(rc, errorCode, $"Failed to ensure hard link from '{_journalPager.FileName}' to: '{dest}', this can be because of manual manipulation of the storage environment directories.", out _);
                _log.Warn(msg);
            }
        }

        // After an invalid transaction was encountered, scan forward at each 4KB boundary looking for the
        // next position holding a transaction that fully validates (hash checked - raw header bytes are
        // never trusted). Recovery resumes from it, so the invalid region is bypassed instead of ending the
        // whole replay. Whether bypassing was safe is decided by VerifyTransactionSequence once the next
        // transaction of THIS environment shows up: a gap in our transaction ids means the region held our
        // own data and the recovery fails; a contiguous sequence means the region belonged to another
        // environment sharing this journal and we lost nothing
        private bool TryFindNextValidTransaction(StorageEnvironmentOptions options, ref Pager.PagerTransactionState txState)
        {
            using var _ = options.DisableOnRecoveryErrorHandler();
            using var __ = options.DisableOnIntegrityErrorOfAlreadySyncedDataHandler();

            long invalid4KbPosition = _readAt4Kb;

            for (; _readAt4Kb < _journalPagerNumberOfAllocated4Kb; _readAt4Kb++)
            {
                if (TryValidateTransaction(options, ref txState, out TransactionHeader* _) is false)
                    continue;

                _resyncedFromInvalid4KbPosition ??= invalid4KbPosition;
                _resyncedToValid4KbPosition ??= _readAt4Kb;
                _unexplainedInvalid4KbPosition ??= invalid4KbPosition;
                return true;
            }

            return false;
        }

        public Guid JournalId;

        // Unique value changed each time we recycle a journal file, to avoid confusing transactions from a previous incarnation with the current one
        public Guid Incarnation { get; private set; }

        private RavenLogger _log;

        private bool CanIgnoreDataIntegrityErrorBecauseTxWasSynced(long transactionId, StorageEnvironmentOptions options)
        {
            // if we have a journal which contains transactions that has been synced and this is the case for current transaction 
            // then we can continue the recovery regardless encountered errors

            return options.IgnoreDataIntegrityErrorsOfAlreadySyncedTransactions &&
                   IsAlreadySyncTransaction(transactionId);
        }
        
        private bool Legacy_IsOldTransactionFromRecycledJournal(TransactionHeader* currentTx, Guid effectiveJournalId)
        {
            if (effectiveJournalId != Guid.Empty)
                return false;

            if (_firstValidTransactionHeader != null && currentTx->TransactionId < _firstValidTransactionHeader->TransactionId)
                return true;

            if (LastTransactionHeader != null && currentTx->TransactionId < LastTransactionHeader->TransactionId)
                return true;

            return false;
        }

        private bool ValidatePagesHash(StorageEnvironmentOptions options, TransactionHeader* current)
        {
            byte* dataPtr = (byte*)current + sizeof(TransactionHeader);

            var size = current->CompressedSize != -1 ? current->CompressedSize : current->UncompressedSize;
            if (size < 0)
            {
                if (ShouldReportIntegrityErrorOf(current, options))
                {
                    RequireHeaderUpdate = true;
                    // negative size is not supported
                    options.InvokeRecoveryError(this, $"Compresses size {current->CompressedSize} is negative", null);
                }

                return false;
            }

            if (size > (_journalPagerNumberOfAllocated4Kb - _readAt4Kb) * 4 * Constants.Size.Kilobyte)
            {
                if (ShouldReportIntegrityErrorOf(current, options))
                {
                    // we can't read past the end of the journal
                    RequireHeaderUpdate = true;
                    var compressLabel = (current->CompressedSize != -1) ? "Compressed" : "Uncompressed";
                    options.InvokeRecoveryError(this,
                        $"Size {size} ({compressLabel}) is too big for the journal size {_journalPagerNumberOfAllocated4Kb * 4 * Constants.Size.Kilobyte}", null);
                }

                return false;
            }

            ulong hash = Hashing.XXHash64.Calculate(dataPtr, (ulong)size, (ulong)current->TransactionId);

            if ((hash ^ current->Hash) == TransactionHeader.IncarnationTag(Incarnation))
                return true;

            if (ShouldReportIntegrityErrorOf(current, options))
            {
                RequireHeaderUpdate = true;
                options.InvokeRecoveryError(this, "Invalid hash signature for transaction: " + current->ToString(), null);
            }

            return false;
        }

        // Only our own entries are reported: an entry of an earlier incarnation of the file decodes to a foreign JournalId and
        // is just the end of the live data, and another environment reports its own corruption
        private bool ShouldReportIntegrityErrorOf(TransactionHeader* current, StorageEnvironmentOptions options)
        {
            return MayBeOwnTransaction(current) && CanIgnoreDataIntegrityErrorBecauseTxWasSynced(current->TransactionId, options) == false;
        }

        // The already-synced leniency is for our own transactions only. An entry that is not ours has nothing to do with
        // our synced state, and ignoring its error would make it pass as valid.
        private bool CanIgnoreIntegrityErrorOfEntry(TransactionHeader* current, StorageEnvironmentOptions options)
        {
            return MayBeOwnTransaction(current) && CanIgnoreDataIntegrityErrorBecauseTxWasSynced(current->TransactionId, options);
        }

        private bool MayBeOwnTransaction(TransactionHeader* current)
        {
            if (JournalId == Guid.Empty)
                return true; // not known yet, so we cannot rule it out

            var effectiveJournalId = current->JournalId.Xor(Incarnation);
            return effectiveJournalId == JournalId || effectiveJournalId == Guid.Empty;
        }

        public override string ToString()
        {
            return _journalPager.ToString();
        }

        public void Complete(ref Pager.State state, ref Pager.PagerTransactionState txState)
        {
            if (_encryptionBuffers != null) // Encryption enabled
            {
                foreach (var buffer in _encryptionBuffers)
                    PlatformSpecific.NativeMemory.Free4KbAlignedMemory(buffer.Pointer, buffer.Size, buffer.AllocatingThread);

                if (txState.ForCrypto?.TryGetValue(_dataPager, out var cryptoState) == true)
                {
                    // we need to iterate from the end in order to filter out pages that was overwritten by later transaction
                    var sortedState = cryptoState.OrderByDescending(x => x.Key);

                    var overflowDetector = new RecoveryOverflowDetector();

                    foreach (var buffer in sortedState)
                    {
                        if (buffer.Value.SkipOnTxCommit)
                            continue;

                        if (buffer.Value.Modified == false)
                            continue; // No modification

                        var pageHeader = (PageHeader*)buffer.Value.Pointer;
                        var numberOfPages = Paging.Paging.GetNumberOfPages(pageHeader);

                        long modifiedPage = buffer.Key;

                        if (overflowDetector.IsOverlappingAnotherPage(modifiedPage, numberOfPages))
                        {
                            // if page is overlapping an already seen page it means this one was freed, we must skip it on tx commit
                            cryptoState[modifiedPage].SkipOnTxCommit = true;
                            continue;
                        }

                        overflowDetector.SetPageChecked(modifiedPage);
                    }
                }
            }

            txState.InvokeBeforeCommitFinalization(_environment, ref state, ref txState);
            txState.InvokeDispose(_environment, ref state, ref txState);
        }

        private static int GetNumberOfPagesFor(long size)
        {
            return checked((int)(size / Constants.Storage.PageSize) + (size % Constants.Storage.PageSize == 0 ? 0 : 1));
        }

        private static long GetNumberOf4KbFor(long size)
        {
            return checked(size / (4 * Constants.Size.Kilobyte) + (size % (4 * Constants.Size.Kilobyte) == 0 ? 0 : 1));
        }

        private string AddResyncInfoDetails()
        {
            if (_resyncedFromInvalid4KbPosition == null)
                return string.Empty;

            return $" The recovery has resumed past an invalid region at positions [{_resyncedFromInvalid4KbPosition * 4 * Constants.Size.Kilobyte} - {_resyncedToValid4KbPosition * 4 * Constants.Size.Kilobyte}) of this journal - the gap most likely means that the invalid region contained transactions of this environment.";
        }

        private string AddSkipTxInfoDetails()
        {
            var details = string.Empty;

            if (_firstSkippedTx != null)
                details += $"first skipped tx - {_firstSkippedTx}";

            if (_lastSkippedTx != null)
                details += $", last skipped tx - {_lastSkippedTx}";

            return details != string.Empty ? $" ({details})" : string.Empty;
        }
    }
}
