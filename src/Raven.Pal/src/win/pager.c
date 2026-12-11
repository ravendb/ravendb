#include <windows.h>
#include <versionhelpers.h>
#include <stdio.h>

#include "rvn.h"
#include "rvn_internal.h"
#include "status_codes.h"
#include "internal_win.h"

extern struct rvn_configuration g_cfg;

static int64_t
_stopwatch(void)
{
    LARGE_INTEGER counter;
    QueryPerformanceCounter(&counter);
    return counter.QuadPart;
}

static int64_t
_elapsed(int64_t start, int64_t now)
{
    static int64_t frequency; /* fixed at boot; benign to race the init */
    if (frequency == 0)
    {
        LARGE_INTEGER freq;
        QueryPerformanceFrequency(&freq);
        frequency = freq.QuadPart;
    }

    int64_t elapsed = now - start;
    return (elapsed / frequency) * 10000000 + (elapsed % frequency) * 10000000 / frequency;
}

#include "../pager_writeback.inl"

PRIVATE int32_t
_writeback_supported(struct handle *handle_ptr)
{
    /* FlushViewOfFile needs a mapping; without one the FlushFileBuffers
       barrier is the only option and the caller falls back to it */
    return handle_ptr->write_address != NULL || handle_ptr->read_address != NULL;
}

PRIVATE int32_t
_writeback_range_start(struct handle *handle_ptr, int64_t offset, int64_t length, int32_t *detailed_error_code)
{
    /* NtFlushVirtualMemory waits for the paging writes (but not the device
       cache), so this is the synchronous push+wait - complete is a no-op */
    if (offset >= handle_ptr->allocation_size)
        return SUCCESS;
    length = rvn_min(length, handle_ptr->allocation_size - offset);
    char *address = (char *)(handle_ptr->write_address != NULL ? handle_ptr->write_address : handle_ptr->read_address) + offset;
    if (!FlushViewOfFile(address, (SIZE_T)length))
    {
        *detailed_error_code = GetLastError();
        return FAIL_FLUSH_VIEW_OF_FILE;
    }
    return SUCCESS;
}

PRIVATE int32_t
_writeback_range_complete(struct handle *handle_ptr, int64_t offset, int64_t length, int32_t *detailed_error_code)
{
    (void)handle_ptr;
    (void)offset;
    (void)length;
    (void)detailed_error_code;
    return SUCCESS;
}

EXPORT int32_t
rvn_pager_get_device_id(void *handle, uint64_t *device_id, int32_t *detailed_error_code)
{
    struct handle *handle_ptr = handle;
    BY_HANDLE_FILE_INFORMATION info;
    if (!GetFileInformationByHandle(handle_ptr->file_handle, &info))
    {
        *detailed_error_code = GetLastError();
        return FAIL_GET_FILE_SIZE;
    }
    *device_id = info.dwVolumeSerialNumber;
    return SUCCESS;
}

int32_t rvn_lock_memory(struct handle *handle, void *mem, int64_t size, int32_t *detailed_error_code)
{
    int32_t rc = SUCCESS;
    if (sizeof(SIZE_T) == 4)
    {
        if (size >= INT32_MAX) // we won't uspport large values on 32 bits
        {
            rc = FAIL_SIZE_INVALID_32_BITS;
            goto Exit;
        }
    }
    if (size <= 0)
    {
        rc = FAIL_SIZE_NEGATIVE_OR_ZERO;
        goto Exit;
    }

    rc = FAIL_LOCK_MEMORY; // unless one of the attempts succeeds
    for (int i = 0; i < 10; ++i)
    {
        if (VirtualLock(mem, (SIZE_T)size) ||
            handle->global_state->open_flags & OPEN_FILE_DO_NOT_CONSIDER_MEMORY_LOCK_FAILURE_AS_CATASTROPHIC_ERROR)
        {
            // note that we *explicitly* account for locked memory even if we failed to do so
            // if we don't consider this as catastrophic error, because otherwise accounting
            // for its removal is really complicated
            g_cfg.memoryLockCallback(size, handle->global_state->file_path);
            rc = SUCCESS;
            break;
        }

        if (!g_cfg.recoveryMemoryLockFailureCallback(size, handle->global_state->file_path))
        {
            rc = FAIL_LOCK_MEMORY;
            break;
        }
    }
Exit:
    *detailed_error_code = GetLastError();
    return rc;
}

EXPORT int32_t
rvn_pager_get_file_size(void *handle,
                        int64_t *total_size,
                        int64_t *phyiscal_size,
                        int32_t *detailed_error_code)
{
    struct handle *handle_ptr = handle;
    if (handle_ptr->global_state->open_flags & OPEN_FILE_ANONYMOUS)
    {
        // the section may be larger than what this pager maps
        *total_size = handle_ptr->allocation_size;
        *phyiscal_size = handle_ptr->allocation_size;
        return SUCCESS;
    }
    FILE_STANDARD_INFO standard_info = {0};

    if (!GetFileInformationByHandleEx(handle_ptr->file_handle, FileStandardInfo, &standard_info, sizeof(FILE_STANDARD_INFO)))
    {
        *detailed_error_code = GetLastError();
        return FAIL_GET_FILE_SIZE;
    }
    *phyiscal_size = standard_info.AllocationSize.QuadPart;
    *total_size = standard_info.EndOfFile.QuadPart;
    return SUCCESS;
}


EXPORT int32_t
rvn_pager_get_next_sparse_region(void* handle,
    int64_t offset,
    int64_t* start,
    int64_t* size,
    int32_t* detailed_error_code)
{
    struct handle *handle_ptr = handle;

    if (handle_ptr->status_flags & PAGER_STATUS_SPARSE_NOT_SUPPORTED)
    {
        *start = -1;
        *size = -1;
        return SUCCESS;
    }

    // Get file size first
    FILE_STANDARD_INFO standard_info = {0};
    if (!GetFileInformationByHandleEx(handle_ptr->file_handle, FileStandardInfo, &standard_info, sizeof(FILE_STANDARD_INFO)))
    {
        *detailed_error_code = GetLastError();
        return FAIL_GET_FILE_SIZE;
    }

    int64_t file_size = standard_info.EndOfFile.QuadPart;
    if (offset >= file_size)
    {
        *start = -1;
        *size = -1;
        return SUCCESS;
    }

    int64_t current_offset = offset;

    while (current_offset < file_size)
    {
        FILE_ALLOCATED_RANGE_BUFFER query_range;
        query_range.FileOffset.QuadPart = current_offset;
        query_range.Length.QuadPart = file_size - current_offset;

        FILE_ALLOCATED_RANGE_BUFFER allocated_range;
        DWORD bytes_returned;

        if (!DeviceIoControl(handle_ptr->file_handle,
                             FSCTL_QUERY_ALLOCATED_RANGES,
                             &query_range,
                             sizeof(query_range),
                             &allocated_range,
                             sizeof(allocated_range),
                             &bytes_returned,
                             NULL))
        {
            DWORD err = GetLastError();
            if (err == ERROR_MORE_DATA)
            {
                // We have at least one range, continue processing
            }
            else
            {
                *detailed_error_code = err;
                return FAIL_SEEK_FILE;
            }
        }

        if (bytes_returned == 0)
        {
            // No allocated ranges from current_offset to EOF - entire region is a hole
            *start = current_offset;
            *size = file_size - current_offset;
            return SUCCESS;
        }

        // Check if there's a hole before this allocated range
        int64_t alloc_start = allocated_range.FileOffset.QuadPart;
        if (alloc_start > current_offset)
        {
            // Found a hole
            *start = current_offset;
            *size = alloc_start - current_offset;
            return SUCCESS;
        }

        // No hole here, move past this allocated range and continue
        int64_t next_offset = alloc_start + allocated_range.Length.QuadPart;
        if (next_offset <= current_offset)
        {
            // Shouldn't happen, but avoid infinite loop
            break;
        }
        current_offset = next_offset;
    }

    // No holes found
    *start = -1;
    *size = -1;
    return SUCCESS;
}


EXPORT int32_t
rvn_pager_set_sparse_region(void *handle,
                            int64_t offset,
                            int64_t size,
                            int32_t *detailed_error_code)
{
    struct handle *handle_ptr = handle;
    if ((handle_ptr->status_flags & PAGER_STATUS_SPARSE) == 0)
    {
        if (handle_ptr->status_flags & PAGER_STATUS_SPARSE_NOT_SUPPORTED)
            return FAIL_SPARSE_NOT_SUPPORTED;

        DWORD fileSystemFlags;
        if (!GetVolumeInformationByHandleW(handle_ptr->file_handle,
                                           NULL, 0, NULL, NULL, &fileSystemFlags, NULL, 0))
        {
            *detailed_error_code = GetLastError();
            return FAIL_GET_VOLUME_DETAILS;
        }
        if ((fileSystemFlags & FILE_SUPPORTS_SPARSE_FILES) == 0)
        {
            handle_ptr->status_flags |= PAGER_STATUS_SPARSE_NOT_SUPPORTED;
            return FAIL_SPARSE_NOT_SUPPORTED;
        }
        if (!DeviceIoControl(handle_ptr->file_handle,
                             FSCTL_SET_SPARSE,
                             NULL,
                             0,
                             NULL,
                             0,
                             NULL,
                             NULL))
        {
            *detailed_error_code = GetLastError();
            return FAIL_SET_SPARSE;
        }
        handle_ptr->status_flags |= PAGER_STATUS_SPARSE;
    }
    DWORD dwTemp;
    FILE_ZERO_DATA_INFORMATION fzdi;
    fzdi.FileOffset.QuadPart = offset;
    fzdi.BeyondFinalZero.QuadPart = offset + size;
    if (!DeviceIoControl(handle_ptr->file_handle,
                         FSCTL_SET_ZERO_DATA,
                         &fzdi,
                         sizeof(fzdi),
                         NULL,
                         0,
                         &dwTemp,
                         NULL))
    {
        *detailed_error_code = GetLastError();
        return FAIL_SET_SPARSE_RANGE;
    }
    return SUCCESS;
}

EXPORT
int32_t rvn_unmap_memory(
    void *handle,
    void *mem,
    int64_t size,
    int32_t *detailed_error_code)
{
    struct handle *handle_ptr = handle;
    *detailed_error_code = 0;
    if (!UnmapViewOfFile(mem))
    {
        *detailed_error_code = GetLastError();
        return FAIL_UNMAP_VIEW_OF_FILE;
    }
    if (handle_ptr->global_state->open_flags & OPEN_FILE_LOCK_MEMORY)
    {
        g_cfg.memoryLockCallback(-size, handle_ptr->global_state->file_path);
    }
    return SUCCESS;
}
EXPORT
int32_t rvn_map_memory(void *handle,
                       int64_t offset,
                       int64_t size,
                       void **mem,
                       int32_t *detailed_error_code)
{
    int32_t rc = SUCCESS;
    if (sizeof(void *) == 4)
    {
        if (size > INT32_MAX)
        {
            rc = FAIL_SIZE_INVALID_32_BITS;
            goto Exit;
        }
    }
    if (size <= 0)
    {
        rc = FAIL_SIZE_NEGATIVE_OR_ZERO;
        goto Exit;
    }

    struct handle *handle_ptr = handle;
    DWORD dwDesiredAccess = (handle_ptr->global_state->open_flags & OPEN_FILE_WRITABLE_MAP) ? (FILE_MAP_READ | FILE_MAP_WRITE) : ((handle_ptr->global_state->open_flags & OPEN_FILE_COPY_ON_WRITE) ? FILE_MAP_COPY : FILE_MAP_READ);

    *mem = MapViewOfFile(handle_ptr->file_mapping_handle,
                         dwDesiredAccess,
                         offset >> 32,
                         (DWORD)offset,
                         (SIZE_T)size);

    if (*mem == NULL)
    {
        rc = FAIL_MAP_VIEW_OF_FILE;
        goto Exit;
    }

    if (handle_ptr->global_state->open_flags & OPEN_FILE_LOCK_MEMORY)
    {
        // intentionally returning the error code & rc from the lock_memory call
        int mem_lock_rc = rvn_lock_memory(handle_ptr, *mem, size, detailed_error_code);
        if (mem_lock_rc != SUCCESS)
        {
            UnmapViewOfFile(*mem);
            *mem = NULL;
            return mem_lock_rc;
        }
    }

Exit:
    *detailed_error_code = GetLastError();
    return rc;
}

char *ConvertLPCWSTRToUTF8(LPCWSTR lpWideCharStr)
{
    int utf8Size = WideCharToMultiByte(CP_UTF8, 0, lpWideCharStr, -1, NULL, 0, NULL, NULL);
    if (utf8Size == 0)
    {
        return NULL;
    }

    char *utf8Str = calloc(utf8Size, sizeof(char));
    if (utf8Str == NULL)
    {
        return NULL;
    }
    int result = WideCharToMultiByte(CP_UTF8, 0, lpWideCharStr, -1, utf8Str, utf8Size, NULL, NULL);
    if (result == 0)
    {
        free(utf8Str);
        return NULL;
    }
    return utf8Str;
}

void delete_global_state(struct handle_global_state *global_state)
{
    if (global_state == NULL)
    {
        return;
    }
    if (global_state->file_path != NULL)
    {
        free(global_state->file_path);
    }
    _free_dirty_bitmaps(global_state->dirty_bitmap);
    DeleteCriticalSection(&global_state->lock);
    free(global_state);
}

static int32_t _open_pager_file(HANDLE h,
                                struct handle_global_state *global_state,
                                int64_t req_file_size,
                                void **handle,
                                void **memory,
                                void **writable_memory,
                                int64_t *memory_size,
                                int32_t *detailed_error_code)
{
    int32_t rc = SUCCESS;
    HANDLE m = INVALID_HANDLE_VALUE;
    struct handle *handle_ptr = NULL;
    void *mem = NULL;
    void *wmem = NULL;

    handle_ptr = calloc(1, sizeof(struct handle));
    if (handle_ptr == NULL)
    {
        rc = FAIL_NOMEM;
        goto Error;
    }
    handle_ptr->global_state = global_state;

    LARGE_INTEGER file_size;
    if (!GetFileSizeEx(h, &file_size) || file_size.QuadPart < 0)
    {
        rc = FAIL_GET_FILE_SIZE;
        goto Error;
    }
    int64_t min_file_size = rvn_max(
        (req_file_size + ALLOCATION_GRANULARITY - 1) & ~(ALLOCATION_GRANULARITY - 1),
        ALLOCATION_GRANULARITY);

    if (min_file_size > file_size.QuadPart && !(global_state->open_flags & OPEN_FILE_READ_ONLY))
    {
        file_size.QuadPart = min_file_size;
        rc = _pre_allocate_file(h, min_file_size, detailed_error_code);
        if (rc != SUCCESS)
            goto Error;
    }
    else if (file_size.QuadPart == 0 && (global_state->open_flags & OPEN_FILE_READ_ONLY))
    {
        // we allow opening zero len files with read only mode, but don't try to map them
        global_state->open_flags |= OPEN_FILE_DO_NOT_MAP;

        handle_ptr->file_handle = h;
        handle_ptr->file_mapping_handle = INVALID_HANDLE_VALUE;
        *memory_size = 0;
        *handle = handle_ptr;
        return SUCCESS;
    }

    DWORD flProtect = (global_state->open_flags & OPEN_FILE_WRITABLE_MAP) || global_state->write_through_view ? PAGE_READWRITE : PAGE_READONLY;
    m = CreateFileMapping(h, NULL, flProtect, 0, 0, NULL);

    if (m == NULL)
    {
        m = INVALID_HANDLE_VALUE;
        rc = FAIL_MMAP64;
        goto Error;
    }

    if ((global_state->open_flags & OPEN_FILE_DO_NOT_MAP))
    {
        handle_ptr->file_handle = h;
        handle_ptr->file_mapping_handle = m;
        *memory_size = file_size.QuadPart;
        *handle = handle_ptr;
        return SUCCESS;
    }

    DWORD dwDesiredAccess = ((global_state->open_flags & OPEN_FILE_COPY_ON_WRITE) ? FILE_MAP_COPY : FILE_MAP_READ);

    mem = MapViewOfFile(m, dwDesiredAccess, 0, 0, 0);
    if (mem == NULL)
    {
        rc = FAIL_MAP_VIEW_OF_FILE;
        goto Error;
    }

    if ((global_state->open_flags & OPEN_FILE_WRITABLE_MAP) || global_state->write_through_view)
    {
        wmem = MapViewOfFile(m, FILE_MAP_WRITE, 0, 0, 0);
        if (wmem == NULL)
        {
            rc = FAIL_MAP_VIEW_OF_FILE;
            goto Error;
        }
    }

    CloseHandle(m);

    m = INVALID_HANDLE_VALUE;

    if (global_state->open_flags & OPEN_FILE_LOCK_MEMORY &&
        // We map the memory twice if we have WRITE access, but in phsyical memory, it ends up being the same
        // thing, so we only lock it once.
        rvn_lock_memory(handle_ptr, mem, file_size.QuadPart, detailed_error_code) != SUCCESS)
    {

        rc = FAIL_LOCK_MEMORY;
        goto Error;
    }

    handle_ptr->file_handle = h;
    handle_ptr->read_address = mem;
    handle_ptr->write_address = wmem;
    handle_ptr->allocation_size = file_size.QuadPart;
    handle_ptr->file_mapping_handle = INVALID_HANDLE_VALUE;
    *handle = handle_ptr;
    *memory = mem;
    *writable_memory = (global_state->open_flags & OPEN_FILE_WRITABLE_MAP) ? wmem : NULL;
    *memory_size = file_size.QuadPart;
    return SUCCESS;

Error:
    *detailed_error_code = GetLastError();
    if (mem != NULL)
    {
        UnmapViewOfFile(mem);
    }
    if (wmem != NULL)
    {
        UnmapViewOfFile(wmem);
    }
    if (m != INVALID_HANDLE_VALUE)
    {
        CloseHandle(m);
    }
    free(handle_ptr);
    return rc;
}

EXPORT int32_t
rvn_init_pager(const char *filename,
               int64_t initial_file_size,
               int32_t open_flags,
               void *prefetch_ring,
               void **handle,
               void **memory,
               void **writable_memory,
               int64_t *memory_size,
               int32_t *detailed_error_code)
{
    (void)prefetch_ring; // no prefetch ring on Windows
    *memory_size = 0;
    *memory = NULL;
    *handle = NULL;
    if (open_flags & OPEN_FILE_ANONYMOUS) // rvn_init_anonymous_pager sets it up, a file pager with it would grow as an anonymous one
    {
        *detailed_error_code = ERROR_INVALID_PARAMETER;
        return FAIL_INVALID_CONFIGURATION;
    }
    HANDLE h = INVALID_HANDLE_VALUE;

    int32_t rc = -1;

    DWORD dwDesiredAccess = ((open_flags & OPEN_FILE_READ_ONLY) | (open_flags & OPEN_FILE_COPY_ON_WRITE)) ? GENERIC_READ : GENERIC_READ | GENERIC_WRITE;
    DWORD dwFlagsAndAttributes = FILE_ATTRIBUTE_NORMAL;
    dwFlagsAndAttributes |= open_flags & OPEN_FILE_TEMPORARY ? FILE_ATTRIBUTE_TEMPORARY | FILE_FLAG_DELETE_ON_CLOSE : 0;
    dwFlagsAndAttributes |= open_flags & OPEN_FILE_SEQUENTIAL_SCAN ? FILE_FLAG_SEQUENTIAL_SCAN : FILE_FLAG_RANDOM_ACCESS;
    dwFlagsAndAttributes |= open_flags & OPEN_FILE_READ_ONLY ? FILE_ATTRIBUTE_READONLY : 0;

    struct handle_global_state *global_state = calloc(1, sizeof(struct handle_global_state));
    if (global_state == NULL)
    {
        *detailed_error_code = GetLastError();
        return FAIL_NOMEM;
    }
    global_state->open_flags = open_flags;
    global_state->ref_count = 1;
    if ((open_flags & OPEN_FILE_DATA_FILE) && (open_flags & (OPEN_FILE_READ_ONLY | OPEN_FILE_DO_NOT_MAP)) == 0 &&
        g_cfg.write_mode != rvn_write_mode_file_io)
        global_state->write_through_view = true;
    InitializeCriticalSection(&global_state->lock);
    LPCWSTR file_path_unicode = (LPCWSTR)filename;
    global_state->file_path = ConvertLPCWSTRToUTF8(file_path_unicode);
    if (global_state->file_path == NULL)
    {
        *detailed_error_code = GetLastError();
        rc = FAIL_NOMEM;
        goto Error;
    }
    h = CreateFileW(file_path_unicode, dwDesiredAccess,
                    FILE_SHARE_DELETE | FILE_SHARE_READ | FILE_SHARE_WRITE,
                    NULL, OPEN_ALWAYS, dwFlagsAndAttributes, NULL);
    if (h == INVALID_HANDLE_VALUE)
    {
        *detailed_error_code = GetLastError();
        rc = FAIL_OPEN_FILE;
        goto Error;
    }

    rc = _open_pager_file(h, global_state, initial_file_size, handle, memory, writable_memory, memory_size, detailed_error_code);
    if (rc == SUCCESS)
        return SUCCESS;

Error:
    if (h != INVALID_HANDLE_VALUE)
    {
        CloseHandle(h);
    }
    delete_global_state(global_state);
    return rc;
}

static int32_t _open_anonymous_pager(HANDLE section,
                                     struct handle_global_state *global_state,
                                     int64_t req_size,
                                     void **handle,
                                     void **memory,
                                     void **writable_memory,
                                     int64_t *memory_size,
                                     int32_t *detailed_error_code)
{
    int32_t rc = SUCCESS;
    void *mem = NULL;
    void *wmem = NULL;
    int64_t size = rvn_max(
        (req_size + ALLOCATION_GRANULARITY - 1) & ~(ALLOCATION_GRANULARITY - 1),
        ALLOCATION_GRANULARITY);

    struct handle *handle_ptr = calloc(1, sizeof(struct handle));
    if (handle_ptr == NULL)
    {
        rc = FAIL_NOMEM;
        goto Error;
    }
    handle_ptr->global_state = global_state;

    if (size > global_state->anonymous_max_size)
    {
        SetLastError(ERROR_NOT_ENOUGH_MEMORY);
        rc = FAIL_ALLOC_FILE;
        goto Error;
    }

    mem = MapViewOfFile(section, FILE_MAP_READ, 0, 0, (SIZE_T)size);
    if (mem == NULL)
    {
        rc = FAIL_MAP_VIEW_OF_FILE;
        goto Error;
    }
    wmem = MapViewOfFile(section, FILE_MAP_WRITE, 0, 0, (SIZE_T)size);
    if (wmem == NULL)
    {
        rc = FAIL_MAP_VIEW_OF_FILE;
        goto Error;
    }

    // The section is SEC_RESERVE: committing through a view commits the section pages for every view,
    // and charges them to the commit limit now, so running out of memory fails here and not on a later access.
    // Pages that are already committed stay as they are.
    if (VirtualAlloc(wmem, (SIZE_T)size, MEM_COMMIT, PAGE_READWRITE) == NULL)
    {
        rc = FAIL_ALLOC_FILE;
        goto Error;
    }

    // both views share the physical pages, so only one is locked
    if (global_state->open_flags & OPEN_FILE_LOCK_MEMORY &&
        rvn_lock_memory(handle_ptr, mem, size, detailed_error_code) != SUCCESS)
    {
        rc = FAIL_LOCK_MEMORY;
        goto Error;
    }

    handle_ptr->file_handle = section;
    handle_ptr->file_mapping_handle = INVALID_HANDLE_VALUE;
    handle_ptr->read_address = mem;
    handle_ptr->write_address = wmem;
    handle_ptr->allocation_size = size;
    *handle = handle_ptr;
    *memory = mem;
    *writable_memory = wmem;
    *memory_size = size;
    return SUCCESS;

Error:
    *detailed_error_code = GetLastError();
    if (mem != NULL)
    {
        UnmapViewOfFile(mem);
    }
    if (wmem != NULL)
    {
        UnmapViewOfFile(wmem);
    }
    free(handle_ptr);
    return rc;
}

EXPORT int32_t
rvn_init_anonymous_pager(const char *name,
                         int64_t initial_size,
                         int64_t max_size,
                         int32_t open_flags,
                         void **handle,
                         void **memory,
                         void **writable_memory,
                         int64_t *memory_size,
                         int32_t *detailed_error_code)
{
    *memory_size = 0;
    *memory = NULL;
    *writable_memory = NULL;
    *handle = NULL;
    HANDLE section = NULL;
    int32_t rc = SUCCESS;

    if (max_size <= 0 || initial_size > max_size ||
        (open_flags & OPEN_FILE_WRITABLE_MAP) == 0 ||
        (open_flags & (OPEN_FILE_READ_ONLY | OPEN_FILE_COPY_ON_WRITE | OPEN_FILE_DO_NOT_MAP | OPEN_FILE_PREFETCH)))
    {
        *detailed_error_code = ERROR_INVALID_PARAMETER;
        return FAIL_INVALID_CONFIGURATION;
    }

    struct handle_global_state *global_state = calloc(1, sizeof(struct handle_global_state));
    if (global_state == NULL)
    {
        *detailed_error_code = GetLastError();
        return FAIL_NOMEM;
    }
    global_state->open_flags = open_flags | OPEN_FILE_ANONYMOUS;
    global_state->ref_count = 1;
    InitializeCriticalSection(&global_state->lock);
    global_state->anonymous_max_size = (max_size + ALLOCATION_GRANULARITY - 1) & ~(ALLOCATION_GRANULARITY - 1);
    global_state->file_path = ConvertLPCWSTRToUTF8((LPCWSTR)name);
    if (global_state->file_path == NULL)
    {
        *detailed_error_code = GetLastError();
        rc = FAIL_NOMEM;
        goto Error;
    }

    // backed by the page file, only reserved: _open_anonymous_pager commits what each pager maps
    section = CreateFileMappingW(INVALID_HANDLE_VALUE, NULL, PAGE_READWRITE | SEC_RESERVE,
                                 (DWORD)((uint64_t)global_state->anonymous_max_size >> 32),
                                 (DWORD)((uint64_t)global_state->anonymous_max_size & 0xFFFFFFFF),
                                 NULL);
    if (section == NULL)
    {
        *detailed_error_code = GetLastError();
        rc = FAIL_MMAP64;
        goto Error;
    }

    rc = _open_anonymous_pager(section, global_state, initial_size, handle, memory, writable_memory, memory_size, detailed_error_code);
    if (rc == SUCCESS)
        return SUCCESS;

Error:
    if (section != NULL)
    {
        CloseHandle(section);
    }
    delete_global_state(global_state);
    return rc;
}

int32_t
rvn_increase_pager_size(void *handle,
                        int64_t new_length,
                        void **new_handle,
                        void **memory,
                        void **writable_memory,
                        int64_t *memory_size,
                        int32_t *detailed_error_code)
{
    struct handle *handle_ptr = handle;
    *memory = NULL;
    *memory_size = 0;

    // writes move to the new view, so the old one is flushed now: a sync only has to flush the newest view
    if (handle_ptr->write_address != NULL && handle_ptr->global_state->write_through_view)
    {
        struct rvn_writeback_stats stats;
        int32_t rc = rvn_pager_writeback_dirty(handle, 1, WRITEBACK_DEFAULT_BLOCK_SIZE, 0, &stats, detailed_error_code);
        if (rc != SUCCESS)
            return rc;
        if (!FlushViewOfFile(handle_ptr->write_address, 0))
        {
            *detailed_error_code = GetLastError();
            return FAIL_FLUSH_VIEW_OF_FILE;
        }
    }

    HANDLE h;
    if (!DuplicateHandle(GetCurrentProcess(),
                         handle_ptr->file_handle,
                         GetCurrentProcess(),
                         &h,
                         0,
                         FALSE,
                         DUPLICATE_SAME_ACCESS))
    {
        *detailed_error_code = GetLastError();
        return FAIL_DUPLICATE_HANDLE;
    }

    EnterCriticalSection(&handle_ptr->global_state->lock);
    int32_t rc = (handle_ptr->global_state->open_flags & OPEN_FILE_ANONYMOUS)
        ? _open_anonymous_pager(h,
                                handle_ptr->global_state, new_length,
                                new_handle, memory, writable_memory,
                                memory_size, detailed_error_code)
        : _open_pager_file(h,
                           handle_ptr->global_state, new_length,
                           new_handle, memory, writable_memory,
                           memory_size, detailed_error_code);
    if (rc == SUCCESS)
    {
        handle_ptr->global_state->ref_count++;
    }
    LeaveCriticalSection(&handle_ptr->global_state->lock);
    if (rc != SUCCESS)
    {
        CloseHandle(h);
    }
    return rc;
}

EXPORT int32_t
rvn_close_pager(
    void *handle,
    int32_t *detailed_error_code)
{
    if (handle == NULL)
    {
        return FAIL_INVALID_HANDLE;
    }
    struct handle *handle_ptr = handle;
    *detailed_error_code = 0;
    int rc = SUCCESS;
    if (!(handle_ptr->global_state->open_flags & OPEN_FILE_DO_NOT_MAP))
    {
        if (handle_ptr->global_state->open_flags & OPEN_FILE_LOCK_MEMORY)
        {
            g_cfg.memoryLockCallback(-handle_ptr->allocation_size, handle_ptr->global_state->file_path);
        }

        if (!UnmapViewOfFile(handle_ptr->read_address))
        {
            *detailed_error_code = GetLastError();
            rc = FAIL_MAP_VIEW_OF_FILE;
        }
        if (handle_ptr->write_address != NULL)
        {
            if (!UnmapViewOfFile(handle_ptr->write_address))
            {
                rc = FAIL_MAP_VIEW_OF_FILE;
                if (*detailed_error_code == 0)
                    *detailed_error_code = GetLastError();
            }
        }
    }
    else if (handle_ptr->file_mapping_handle != INVALID_HANDLE_VALUE) // OPEN_FILE_DO_NOT_MAP; a zero length read-only file has no mapping
    {
        if (!CloseHandle(handle_ptr->file_mapping_handle))
        {
            if (*detailed_error_code == 0)
                *detailed_error_code = GetLastError();
            if (rc == SUCCESS)
                rc = FAIL_CLOSE;
        }
    }
    if (!CloseHandle(handle_ptr->file_handle))
    {
        if (*detailed_error_code == 0)
            *detailed_error_code = GetLastError();
        if (rc == SUCCESS)
            rc = FAIL_CLOSE;
    }
    EnterCriticalSection(&handle_ptr->global_state->lock);
    uint32_t refs = --handle_ptr->global_state->ref_count;
    LeaveCriticalSection(&handle_ptr->global_state->lock);

    if (refs == 0)
    {
        // here we _know_ we are the only ones
        delete_global_state(handle_ptr->global_state);
    }
    free(handle_ptr);
    return rc;
}

EXPORT int32_t
rvn_sync_pager(void *handle,
               int32_t *detailed_error_code)
{
    struct handle *handle_ptr = handle;
    if (handle_ptr->write_address != NULL && handle_ptr->global_state->write_through_view &&
        !FlushViewOfFile(handle_ptr->write_address, 0))
    {
        *detailed_error_code = GetLastError();
        return FAIL_SYNC_FILE;
    }
    if (!FlushFileBuffers(handle_ptr->file_handle))
    {
        *detailed_error_code = GetLastError();
        return FAIL_SYNC_FILE;
    }
    return SUCCESS;
}

EXPORT
int32_t rvn_pager_get_file_handle(
    void *handle,
    void **file_handle,
    int32_t *detailed_error_code)
{
    struct handle *handle_ptr = handle;
    HANDLE h;
    if (!DuplicateHandle(GetCurrentProcess(),
                         handle_ptr->file_handle,
                         GetCurrentProcess(),
                         &h,
                         0,
                         FALSE,
                         DUPLICATE_SAME_ACCESS))
    {
        *file_handle = NULL;
        *detailed_error_code = GetLastError();
        return FAIL_DUPLICATE_HANDLE;
    }
    *file_handle = h;
    return SUCCESS;
}

int32_t rvn_write_file_io(
    void *handle,
    struct page_to_write *buffers,
    int32_t count,
    int32_t *detailed_error_code)
{
    struct handle *handle_ptr = handle;
    OVERLAPPED ov = {0};
    for (int32_t i = 0; i < count; i++)
    {
        int64_t offset = buffers[i].page_num * VORON_PAGE_SIZE;
        int64_t size = (int64_t)buffers[i].count_of_pages * VORON_PAGE_SIZE;
        char *ptr = buffers[i].ptr;
        while (size > 0)
        {
            ov.Offset = (DWORD)offset;
            ov.OffsetHigh = (DWORD)(offset >> 32);

            int32_t size_to_write = (int32_t)(rvn_min(size, INT32_MAX));
            if (WriteFile(handle_ptr->file_handle, ptr, size_to_write, NULL, &ov))
            {
                offset += size_to_write;
                ptr += size_to_write;
                size -= size_to_write;
                continue;
            }
            *detailed_error_code = GetLastError();
            return FAIL_WRITE_FILE;
        }
    }
    _mark_dirty_pages(handle, buffers, count);
    return SUCCESS;
}

static int32_t
rvn_write_view(void *handle, struct page_to_write *buffers, int32_t count, int32_t *detailed_error_code)
{
    struct handle *handle_ptr = handle;
    for (int32_t i = 0; i < count; i++)
    {
        int64_t offset = buffers[i].page_num * VORON_PAGE_SIZE;
        int64_t size = (int64_t)buffers[i].count_of_pages * VORON_PAGE_SIZE;
        if (offset + size > handle_ptr->allocation_size)
        {
            *detailed_error_code = ERROR_INVALID_PARAMETER;
            return FAIL_WRITE_FILE;
        }
        memcpy((char *)handle_ptr->write_address + offset, buffers[i].ptr, (size_t)size);
    }
    _mark_dirty_pages(handle, buffers, count);
    return SUCCESS;
}

EXPORT
rvn_writer rvn_get_writer(void *handle)
{
    return ((struct handle *)handle)->global_state->write_through_view ? rvn_write_view : rvn_write_file_io;
}

// data files are written through a mapped view (Mmap, the default) or with WriteFile (FileIo); Windows has no write ring
PRIVATE int32_t
rvn_one_time_init(int32_t *detailed_error_code)
{
    switch (g_cfg.write_mode)
    {
    case rvn_mode_default:
    case rvn_write_mode_mmap:
        g_cfg.write_mode = rvn_write_mode_mmap;
        return SUCCESS;
    case rvn_write_mode_file_io:
        return SUCCESS;
    default:
        *detailed_error_code = ERROR_NOT_SUPPORTED;
        return FAIL_INVALID_CONFIGURATION;
    }
}

EXPORT int32_t
rvn_io_ring_limit_files_for_testing(int32_t max)
{
    (void)max;
    return SUCCESS;
}

EXPORT int32_t
rvn_pager_prefetch(void *handle, int64_t offset, int64_t length)
{
    // no prefetch ring on Windows: the data file is opened with FILE_FLAG_RANDOM_ACCESS and the memory manager pages it in
    (void)handle;
    (void)offset;
    (void)length;
    return 0;
}

EXPORT int32_t
rvn_pager_will_need(void *handle, int64_t offset, int64_t length)
{
    (void)handle;
    (void)offset;
    (void)length;
    return 0;
}

EXPORT int32_t
rvn_pager_start_reads(void *handle, int64_t *offsets, int32_t count)
{
    (void)handle;
    (void)offsets;
    (void)count;
    return 0;
}

EXPORT int32_t
rvn_prefetch_ring_read_pages(void *ring, int64_t ticket, const int64_t *offsets, int32_t count, uint32_t group)
{
    (void)ring;
    (void)ticket;
    (void)offsets;
    (void)count;
    (void)group;
    return 0;
}

EXPORT int32_t
rvn_prefetch_ring_create(int32_t ring_entries, int32_t max_files, int32_t queue_size, int32_t max_groups,
    rvn_reads_done on_reads_done, void *on_reads_done_context, void **ring, int32_t *detailed_error_code)
{
    (void)max_groups;
    (void)on_reads_done;
    (void)on_reads_done_context;
    (void)ring_entries;
    (void)max_files;
    (void)queue_size;
    *ring = NULL;
    *detailed_error_code = 0;
    return FAIL_CREATE_IO_RING; // no prefetch ring on Windows
}

EXPORT int32_t
rvn_prefetch_ring_destroy(void *ring, int32_t *detailed_error_code)
{
    (void)ring;
    *detailed_error_code = 0;
    return FAIL_INVALID_HANDLE;
}

EXPORT int32_t
rvn_prefetch_ring_fail_submits(void *ring, int32_t count, int32_t error, int32_t give_up_ms)
{
    (void)ring;
    (void)count;
    (void)error;
    (void)give_up_ms;
    return FAIL_INVALID_HANDLE;
}

EXPORT int32_t
rvn_prefetch_ring_stats(void *ring, struct rvn_prefetch_ring_stats *stats)
{
    (void)ring;
    memset(stats, 0, sizeof(*stats));
    return FAIL_INVALID_HANDLE;
}

EXPORT int32_t
rvn_pager_get_prefetch_info(void *handle, struct rvn_pager_prefetch_info *info)
{
    (void)handle;
    info->request_size = 0; // PrefetchVirtualMemory takes a whole range
    info->ticket = -1;
    return SUCCESS;
}
