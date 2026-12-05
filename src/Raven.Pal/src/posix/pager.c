#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif

#include <unistd.h>
#include <stdlib.h>
#include <stdio.h>
#include <sys/types.h>
#include <fcntl.h>
#include <errno.h>
#include <sys/mman.h>
#if __linux__
#include <sys/sysmacros.h>
#endif
#include <string.h>
#include <assert.h>
#include <sys/stat.h>
#include <unistd.h>
#include <libgen.h>
#include <limits.h>
#include <string.h>
#include <time.h>
#if !__APPLE__
#include <sys/eventfd.h>
#endif
#include "rvn.h"
#include "rvn_internal.h"
#include "status_codes.h"
#include "internal_posix.h"

extern struct rvn_configuration g_cfg;

static int64_t
_stopwatch(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (int64_t)ts.tv_sec * 1000000000 + ts.tv_nsec;
}

static int64_t
_elapsed(int64_t start, int64_t now)
{
    return (now - start) / 100;
}

#include "../pager_writeback.inl"

EXPORT int32_t
rvn_pager_get_device_id(void *handle, uint64_t *device_id, int32_t *detailed_error_code)
{
    struct handle *handle_ptr = handle;
    struct stat st;
    if (fstat(handle_ptr->file_fd, &st) == -1)
    {
        *detailed_error_code = errno;
        return FAIL_STAT_FILE;
    }
    *device_id = (uint64_t)st.st_dev;
    return SUCCESS;
}

int32_t rvn_lock_memory(struct handle *handle, void *mem, int64_t size, int32_t *detailed_error_code)
{
    int32_t rc = SUCCESS;
    if (sizeof(size_t) == 4)
    {
        if (size >= INT32_MAX) /* we won't uspport large values on 32 bits */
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

    if (!mlock(mem, size) ||
        handle->global_state->open_flags & OPEN_FILE_DO_NOT_CONSIDER_MEMORY_LOCK_FAILURE_AS_CATASTROPHIC_ERROR)
    {
        // note that we *explicitly* account for locked memory even if we failed to do so
        // if we don't consider this as catastrophic error, because otherwise accounting
        // for its removal is really complicated
        g_cfg.memoryLockCallback(size, handle->global_state->file_path);
        return SUCCESS;
    }
    rc = FAIL_LOCK_MEMORY;
Exit:
    *detailed_error_code = errno;
    return rc;
}

int32_t _open_pager_file(int fd,
                         struct handle_global_state *global_state,
                         int64_t req_file_size,
                         void **handle,
                         void **memory,
                         void **writable_memory,
                         int64_t *memory_size,
                         int32_t *detailed_error_code)
{
    bool errno_available = true;
    int32_t rc = SUCCESS;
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

    int64_t min_file_size = rvn_max(
        (req_file_size + ALLOCATION_GRANULARITY - 1) & ~(ALLOCATION_GRANULARITY - 1),
        ALLOCATION_GRANULARITY);

    struct stat st;
    if (fstat(fd, &st) == -1)
    {
        rc = FAIL_STAT_FILE;
        goto Error;
    }

    if (min_file_size > st.st_size && !(global_state->open_flags & OPEN_FILE_READ_ONLY))
    {
        rc = _allocate_file_space(fd, st.st_size, min_file_size, detailed_error_code);
        st.st_size = min_file_size;
        if (rc != SUCCESS)
        {
            // Errno is not supported by _allocate_file_space; the correct value is already set.
            errno_available = false;
            goto Error;
        }
         
        if ((global_state->open_flags & OPEN_FILE_TEMPORARY) == 0 && _sync_directory_allowed(fd) == SYNC_DIR_ALLOWED)
        {
            rc = _sync_directory_for(global_state->file_path, detailed_error_code);
            if (rc != SUCCESS)
            {
                // _sync_directory_for sets the actual detailed_error_code. 
                // The errno for this case might be the exception we received for closing the file descriptor (overriding the original issue).                
                errno_available = false;
                goto Error;
            }
        }
    }
    else if (st.st_size == 0 && (global_state->open_flags & OPEN_FILE_READ_ONLY))
    {
        handle_ptr->global_state->open_flags |= OPEN_FILE_DO_NOT_MAP;
        // we allow opening zero len files with read only mode, but don't try to map them
        handle_ptr->file_fd = fd;
        *memory_size = 0;
        *handle = handle_ptr;
        return SUCCESS;
    }

#if !__APPLE__
    // a file read from start to end (journal recovery): a larger read-ahead window than the device's (advisory)
    if (global_state->open_flags & OPEN_FILE_SEQUENTIAL_SCAN)
        (void)posix_fadvise(fd, 0, 0, POSIX_FADV_SEQUENTIAL);
    // reads through the descriptor (the prefetch ring, rvn_pager_start_reads) read only what they ask for; the advice is on
    // the open file, and it does not change the read-around of its mapping
    else if (global_state->open_flags & (OPEN_FILE_PREFETCH | OPEN_FILE_RANDOM_ACCESS))
        (void)posix_fadvise(fd, 0, 0, POSIX_FADV_RANDOM);
#endif

    if ((global_state->open_flags & OPEN_FILE_DO_NOT_MAP))
    {
        handle_ptr->file_fd = fd;
        handle_ptr->allocation_size = st.st_size;
        *memory_size = st.st_size;
        *handle = handle_ptr;
        return SUCCESS;
    }

    int32_t mmap_flags = (global_state->open_flags & OPEN_FILE_COPY_ON_WRITE) ? MAP_PRIVATE : MAP_SHARED;
    mem = rvn_mmap(NULL, st.st_size, PROT_READ, mmap_flags, fd, 0L);
    if (mem == MAP_FAILED)
    {
        rc = FAIL_MAP_VIEW_OF_FILE;
        goto Error;
    }
    if (global_state->open_flags & OPEN_FILE_RANDOM_ACCESS)
    {
        // a fault reads only the pages it touches, instead of the device's read-ahead window
        // (advisory: a failure leaves the default read-around)
        (void)madvise(mem, st.st_size, MADV_RANDOM);
    }

    if (global_state->open_flags & OPEN_FILE_WRITABLE_MAP)
    {
        wmem = rvn_mmap(NULL, st.st_size, PROT_READ | PROT_WRITE, mmap_flags, fd, 0L);
        if (wmem == MAP_FAILED)
        {
            rc = FAIL_MAP_VIEW_OF_FILE;
            goto Error;
        }
    }

    if (global_state->open_flags & OPEN_FILE_LOCK_MEMORY &&
        // We map the memory twice if we have WRITE access, but in phsyical memory, it ends up being the same
        // thing, so we only lock it once.
        rvn_lock_memory(handle_ptr, mem, st.st_size, detailed_error_code) != SUCCESS)
    {
        rc = FAIL_LOCK_MEMORY;
        goto Error;
    }

    handle_ptr->file_fd = fd;
    handle_ptr->read_address = mem;
    handle_ptr->write_address = wmem;
    handle_ptr->allocation_size = st.st_size;
    *handle = handle_ptr;
    *memory = mem;
    *writable_memory = wmem;
    *memory_size = st.st_size;
    return SUCCESS;

Error:
    if (errno_available)
    {
        *detailed_error_code = errno;
    }
    if (mem != NULL && mem != MAP_FAILED)
    {
        munmap(mem, st.st_size);
    }
    if (wmem != NULL && wmem != MAP_FAILED)
    {
        munmap(wmem, st.st_size);
    }
    close(fd);
    free(handle_ptr);
    return rc;
}

void delete_global_state(struct handle_global_state *global_state)
{
    if (global_state == NULL)
        return;
    if (global_state->writes_arena.eventfd != -1)
        close(global_state->writes_arena.eventfd);
    if (global_state->fsync_dir_arena.eventfd != -1)
        close(global_state->fsync_dir_arena.eventfd);
    free(global_state->writes_arena.arena);
    free(global_state->fsync_dir_arena.arena);
    _free_dirty_bitmaps(global_state->dirty_bitmap);
    rvn_io_ring_unregister_file(global_state);
    if (global_state->prefetch_ring != NULL)
        rvn_prefetch_unregister(global_state->prefetch_ring, global_state->prefetch_ticket);
    free(global_state->file_path);
    pthread_mutex_destroy(&global_state->writes_arena.lock);
    pthread_mutex_destroy(&global_state->fsync_dir_arena.lock);
    free(global_state);
}

// Without sysfs queue limits for the device (overlayfs, tmpfs, macOS): every common device reads 128 KB whole
#define DEFAULT_PREFETCH_REQUEST_SIZE (128 * 1024)

#if __linux__
PRIVATE int64_t
_read_queue_limit_kb(unsigned int major_number, unsigned int minor_number, const char *name)
{
    // /sys/dev/block/<major>:<minor> is a link to the device's directory. A partition's directory sits inside its disk's
    // and has no queue/ of its own; the kernel resolves "../queue" through the link to the disk's limits. For nvme0n1p1
    // (259:1): /sys/dev/block/259:1/queue does not exist, /sys/dev/block/259:1/../queue is .../nvme0n1/queue.
    const char *dirs[] = {"queue", "../queue"};
    for (int i = 0; i < 2; i++)
    {
        char path[128];
        snprintf(path, sizeof(path), "/sys/dev/block/%u:%u/%s/%s", major_number, minor_number, dirs[i], name);
        FILE *file = fopen(path, "r");
        if (file == NULL)
            continue;
        long long kb = 0;
        int parsed = fscanf(file, "%lld", &kb) == 1;
        fclose(file);
        if (parsed)
            return kb;
    }
    return 0;
}
#endif

/* The largest WILLNEED request the device of fd reads whole. This mirrors the kernel's own logic in force_page_cache_ra
   (mm/readahead.c), which truncates a WILLNEED request to max(io_pages, ra_pages), the device's max_sectors_kb and
   read_ahead_kb, and silently drops the rest. */
PRIVATE int64_t
_prefetch_request_size(int fd)
{
#if __linux__
    struct stat st;
    if (fstat(fd, &st) != 0)
        return DEFAULT_PREFETCH_REQUEST_SIZE;
    int64_t read_ahead_kb = _read_queue_limit_kb(major(st.st_dev), minor(st.st_dev), "read_ahead_kb");
    int64_t max_sectors_kb = _read_queue_limit_kb(major(st.st_dev), minor(st.st_dev), "max_sectors_kb");
    int64_t kb = rvn_max(read_ahead_kb, max_sectors_kb);
    return kb > 0 ? kb * 1024 : DEFAULT_PREFETCH_REQUEST_SIZE;
#else
    (void)fd;
    return DEFAULT_PREFETCH_REQUEST_SIZE;
#endif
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
    *memory_size = 0;
    *memory = NULL;
    *handle = NULL;
    int32_t rc = SUCCESS;
    int fd = -1;

    assert(filename);
    assert(filename[0] != '\0');

    if (open_flags & OPEN_FILE_ANONYMOUS) // rvn_init_anonymous_pager sets it up, a file pager with it would grow as an anonymous one
    {
        *detailed_error_code = EINVAL;
        return FAIL_INVALID_CONFIGURATION;
    }

    struct handle_global_state *global_state = calloc(1, sizeof(struct handle_global_state));
    if (global_state == NULL)
    {
        *detailed_error_code = ENOMEM;
        return FAIL_NOMEM;
    }

    global_state->open_flags = open_flags;
    global_state->ref_count = 1;
    global_state->io_ring_file = -1;
    global_state->prefetch_ticket = -1;
    global_state->prefetch_request_size = DEFAULT_PREFETCH_REQUEST_SIZE;
    global_state->writes_arena = (struct arena){.eventfd = -1};
    global_state->fsync_dir_arena = (struct arena){.eventfd = -1};
    global_state->writes_arena.lock = (pthread_mutex_t)PTHREAD_MUTEX_INITIALIZER;
    global_state->fsync_dir_arena.lock = (pthread_mutex_t)PTHREAD_MUTEX_INITIALIZER;
#if !__APPLE__
    global_state->writes_arena.eventfd = eventfd(0, EFD_CLOEXEC);
    if (global_state->writes_arena.eventfd == -1)
    {
        *detailed_error_code = errno;
        rc = FAIL_CREATE_EVENTFD;
        goto Error;
    }
    global_state->fsync_dir_arena.eventfd = eventfd(0, EFD_CLOEXEC);
    if (global_state->fsync_dir_arena.eventfd == -1)
    {
        *detailed_error_code = errno;
        rc = FAIL_CREATE_EVENTFD;
        goto Error;
    }
#endif
    if (g_cfg.write_mode == rvn_write_mode_io_ring &&
        !io_ring_setup_successful())
    {
        *detailed_error_code = ENOTSUP;
        rc = FAIL_CREATE_IO_RING;
        goto Error;
    }

    // have to copy, dirname is mutating the buffer
    char *dup_path = strdup(filename);
    if (dup_path == NULL)
    {
        *detailed_error_code = errno;
        rc = FAIL_NOMEM;
        goto Error;
    }
    char *directory = dirname(dup_path);
    rc = _ensure_path_exists(directory, detailed_error_code);
    free(dup_path);
    if (rc != SUCCESS)
        goto Error;

    global_state->file_path = strdup(filename);
    if (global_state->file_path == NULL)
    {
        *detailed_error_code = errno;
        rc = FAIL_NOMEM;
        goto Error;
    }

    int flags = ((open_flags & OPEN_FILE_READ_ONLY) | (open_flags & OPEN_FILE_COPY_ON_WRITE)) ? O_RDONLY : O_RDWR | O_CREAT;
    fd = open(filename, flags | O_CLOEXEC, S_IWUSR | S_IRUSR);
    if (fd == -1)
    {
        rc = FAIL_OPEN_FILE;
        *detailed_error_code = errno;
        goto Error;
    }

    rc = _open_pager_file(fd, global_state, initial_file_size, handle, memory, writable_memory, memory_size, detailed_error_code);
    fd = -1;  // _open_pager_file takes ownership of fd in all cases:
    if (rc != SUCCESS)
        goto Error;

    if (_uses_write_ring(open_flags))
    {
        rc = rvn_io_ring_register_file(global_state, ((struct handle *)*handle)->file_fd, detailed_error_code);
        if (rc != SUCCESS)
            goto ClosePager;
    }

    if (open_flags & OPEN_FILE_PREFETCH)
        global_state->prefetch_request_size = _prefetch_request_size(((struct handle *)*handle)->file_fd);

    if ((open_flags & OPEN_FILE_PREFETCH) && prefetch_ring != NULL)
    {
        rc = rvn_prefetch_register(prefetch_ring, ((struct handle *)*handle)->file_fd, &global_state->prefetch_ticket, detailed_error_code);
        if (rc != SUCCESS)
            goto ClosePager;
        global_state->prefetch_ring = prefetch_ring;
    }
    return SUCCESS;

ClosePager:
{
    int32_t ignored;
    rvn_close_pager(*handle, &ignored); // last reference: also deletes the global state
    *handle = NULL;
    *memory = NULL;
    *writable_memory = NULL;
    *memory_size = 0;
    return rc;
}

Error:
    if (fd != -1)
    {
        close(fd);
    }
    delete_global_state(global_state);
    return rc;
}

static int32_t
_open_anonymous_pager(int fd,
                      struct handle_global_state *global_state,
                      int64_t req_size,
                      void **handle,
                      void **memory,
                      void **writable_memory,
                      int64_t *memory_size,
                      int32_t *detailed_error_code)
{
    int32_t rc = SUCCESS;
    void *mem = MAP_FAILED;
    void *wmem = MAP_FAILED;
    int64_t size = rvn_max(
        (req_size + ALLOCATION_GRANULARITY - 1) & ~(ALLOCATION_GRANULARITY - 1),
        ALLOCATION_GRANULARITY);

    struct handle *handle_ptr = calloc(1, sizeof(struct handle));
    if (handle_ptr == NULL)
    {
        *detailed_error_code = ENOMEM;
        rc = FAIL_NOMEM;
        goto Error;
    }
    handle_ptr->global_state = global_state;

    if (size > global_state->anonymous_max_size)
    {
        *detailed_error_code = ENOSPC;
        rc = FAIL_ALLOC_FILE;
        goto Error;
    }

    rc = _commit_anonymous_file(fd, size, detailed_error_code);
    if (rc != SUCCESS)
        goto Error;

    // from here on a failure keeps the range committed; the next grow reuses it
    mem = rvn_mmap(NULL, size, PROT_READ, MAP_SHARED, fd, 0L);
    if (mem == MAP_FAILED)
    {
        *detailed_error_code = errno;
        rc = FAIL_MAP_VIEW_OF_FILE;
        goto Error;
    }
    wmem = rvn_mmap(NULL, size, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0L);
    if (wmem == MAP_FAILED)
    {
        *detailed_error_code = errno;
        rc = FAIL_MAP_VIEW_OF_FILE;
        goto Error;
    }

    // both views share the physical pages, so only one is locked
    if ((global_state->open_flags & OPEN_FILE_LOCK_MEMORY) &&
        rvn_lock_memory(handle_ptr, mem, size, detailed_error_code) != SUCCESS)
    {
        rc = FAIL_LOCK_MEMORY;
        goto Error;
    }

    handle_ptr->file_fd = fd;
    handle_ptr->read_address = mem;
    handle_ptr->write_address = wmem;
    handle_ptr->allocation_size = size;
    *handle = handle_ptr;
    *memory = mem;
    *writable_memory = wmem;
    *memory_size = size;
    return SUCCESS;

Error:
    if (mem != MAP_FAILED)
        munmap(mem, size);
    if (wmem != MAP_FAILED)
        munmap(wmem, size);
    close(fd);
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
    int32_t rc = SUCCESS;
    int fd = -1;

    assert(name);

    if (max_size <= 0 || initial_size > max_size ||
        (open_flags & OPEN_FILE_WRITABLE_MAP) == 0 ||
        (open_flags & (OPEN_FILE_READ_ONLY | OPEN_FILE_COPY_ON_WRITE | OPEN_FILE_DO_NOT_MAP | OPEN_FILE_PREFETCH)))
    {
        *detailed_error_code = EINVAL;
        return FAIL_INVALID_CONFIGURATION;
    }

    struct handle_global_state *global_state = calloc(1, sizeof(struct handle_global_state));
    if (global_state == NULL)
    {
        *detailed_error_code = ENOMEM;
        return FAIL_NOMEM;
    }

    global_state->open_flags = open_flags | OPEN_FILE_ANONYMOUS;
    global_state->ref_count = 1;
    global_state->io_ring_file = -1;
    global_state->prefetch_ticket = -1;
    global_state->prefetch_request_size = DEFAULT_PREFETCH_REQUEST_SIZE;
    global_state->writes_arena = (struct arena){.eventfd = -1};
    global_state->fsync_dir_arena = (struct arena){.eventfd = -1};
    global_state->writes_arena.lock = (pthread_mutex_t)PTHREAD_MUTEX_INITIALIZER;
    global_state->fsync_dir_arena.lock = (pthread_mutex_t)PTHREAD_MUTEX_INITIALIZER;
    global_state->anonymous_max_size = (max_size + ALLOCATION_GRANULARITY - 1) & ~(ALLOCATION_GRANULARITY - 1);

    global_state->file_path = strdup(name);
    if (global_state->file_path == NULL)
    {
        *detailed_error_code = errno;
        rc = FAIL_NOMEM;
        goto Error;
    }

    rc = _create_anonymous_file(name, global_state->anonymous_max_size, &fd, detailed_error_code);
    if (rc != SUCCESS)
        goto Error;

    rc = _open_anonymous_pager(fd, global_state, initial_size, handle, memory, writable_memory, memory_size, detailed_error_code);
    if (rc != SUCCESS) // _open_anonymous_pager takes ownership of fd in all cases
        goto Error;

    return SUCCESS;

Error:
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

    int new_fd = fcntl(handle_ptr->file_fd, F_DUPFD_CLOEXEC, 0);
    if (new_fd == -1)
    {
        *new_handle = NULL;
        *detailed_error_code = errno;
        return FAIL_DUPLICATE_HANDLE;
    }
    int32_t rc = SUCCESS;
    int lock_rc = pthread_mutex_lock(&handle_ptr->global_state->writes_arena.lock);
    if (lock_rc)
    {
        *detailed_error_code = lock_rc;
        rc = FAIL_MUTEX_LOCK;
        goto error;
    }
    rc = (handle_ptr->global_state->open_flags & OPEN_FILE_ANONYMOUS)
        ? _open_anonymous_pager(new_fd, handle_ptr->global_state, new_length, new_handle, memory, writable_memory, memory_size, detailed_error_code)
        : _open_pager_file(new_fd, handle_ptr->global_state, new_length, new_handle, memory, writable_memory, memory_size, detailed_error_code);
    new_fd = -1; // both now own new_fd 
    if (rc == SUCCESS)
    {
        handle_ptr->global_state->ref_count++;
    }
    int unlock_rc = pthread_mutex_unlock(&handle_ptr->global_state->writes_arena.lock);
    if (unlock_rc && rc == SUCCESS)
    {
        *detailed_error_code = unlock_rc;
        rc = FAIL_MUTEX_UNLOCK;
        goto error;
    }
error:
    if (rc != SUCCESS)
    {
        if(new_fd != -1)
            close(new_fd);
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

        if (munmap(handle_ptr->read_address, handle_ptr->allocation_size))
        {
            *detailed_error_code = errno;
            rc = FAIL_MAP_VIEW_OF_FILE;
        }
        if (handle_ptr->global_state->open_flags & OPEN_FILE_WRITABLE_MAP)
        {
            if (munmap(handle_ptr->write_address, handle_ptr->allocation_size))
            {
                *detailed_error_code = errno;
                rc = FAIL_MAP_VIEW_OF_FILE;
            }
        }
    }

    if (close(handle_ptr->file_fd))
    {
        if (*detailed_error_code == 0)
            *detailed_error_code = errno;
        if (rc == SUCCESS)
            rc = FAIL_CLOSE;
    }

    int lock_rc = pthread_mutex_lock(&handle_ptr->global_state->writes_arena.lock);
    if (lock_rc && rc == SUCCESS)
    {
        *detailed_error_code = lock_rc;
        rc = FAIL_MUTEX_LOCK;
    }
    uint32_t refs = --handle_ptr->global_state->ref_count;
    int unlock_rc = pthread_mutex_unlock(&handle_ptr->global_state->writes_arena.lock);
    if (unlock_rc && rc == SUCCESS)
    {
        *detailed_error_code = unlock_rc;
        rc = FAIL_MUTEX_UNLOCK;
    }
    if (refs == 0)
    {
        delete_global_state(handle_ptr->global_state);
    }
    free(handle_ptr);
    return rc;
}

EXPORT
int32_t rvn_pager_get_file_handle(
    void *handle,
    void **file_handle,
    int32_t *detailed_error_code)
{
    struct handle *handle_ptr = handle;
    int new_fd = fcntl(handle_ptr->file_fd, F_DUPFD_CLOEXEC, 0);
    if (new_fd == -1)
    {
        *file_handle = NULL;
        *detailed_error_code = errno;
        return FAIL_DUPLICATE_HANDLE;
    }
    /* intentionally passing the fd this way */
    *file_handle = (void *)(intptr_t)new_fd;
    return SUCCESS;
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
        // the object may be larger than what this pager maps (macOS creates it at its max size)
        *total_size = (int64_t)handle_ptr->allocation_size;
        *phyiscal_size = (int64_t)handle_ptr->allocation_size;
        return SUCCESS;
    }
    struct stat st;
    if (fstat(handle_ptr->file_fd, &st) == -1)
    {
        *detailed_error_code = errno;
        return FAIL_GET_FILE_SIZE;
    }
    *total_size = st.st_size;
    *phyiscal_size = st.st_blocks * 512;
    return SUCCESS;
}

EXPORT int32_t
rvn_pager_set_sparse_region(void *handle,
                            int64_t offset,
                            int64_t size,
                            int32_t *detailed_error_code)
{
    struct handle *handle_ptr = handle;
    if (handle_ptr->global_state->status_flags & PAGER_STATUS_SPARSE_NOT_SUPPORTED)
    {
        return FAIL_SPARSE_NOT_SUPPORTED;
    }
    int rc;

#if __APPLE__
    fpunchhole_t punchhole = {0};
    punchhole.fp_offset = offset;
    punchhole.fp_length = size;
    rc = fcntl(handle_ptr->file_fd, F_PUNCHHOLE, &punchhole);
#else
    rc = fallocate(handle_ptr->file_fd, FALLOC_FL_PUNCH_HOLE | FALLOC_FL_KEEP_SIZE, offset, size);
#endif
    if (rc == 0)
        return SUCCESS;

    if (errno == ENOTSUP)
    {
        handle_ptr->global_state->status_flags |= PAGER_STATUS_SPARSE_NOT_SUPPORTED;
        return FAIL_SPARSE_NOT_SUPPORTED;
    }

    *detailed_error_code = errno;
    return FAIL_SET_SPARSE_RANGE;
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
    if (munmap(mem, size))
    {
        *detailed_error_code = errno;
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
    *mem = NULL;
    if (sizeof(void *) == 4)
    {
        if (size > INT32_MAX)
        {
            rc = FAIL_SIZE_INVALID_32_BITS;
            goto Error;
        }
    }
    if (size <= 0)
    {
        rc = FAIL_SIZE_NEGATIVE_OR_ZERO;
        goto Error;
    }

    struct handle *handle_ptr = handle;

    int32_t mmap_flags = (handle_ptr->global_state->open_flags & OPEN_FILE_COPY_ON_WRITE) ? MAP_PRIVATE : MAP_SHARED;
    int32_t prot = (handle_ptr->global_state->open_flags & OPEN_FILE_WRITABLE_MAP) ? PROT_READ | PROT_WRITE : PROT_READ;
    *mem = rvn_mmap(NULL, size, prot, mmap_flags, handle_ptr->file_fd, offset);
    if (*mem == MAP_FAILED)
    {
        rc = FAIL_MAP_VIEW_OF_FILE;
        goto Error;
    }

    if (handle_ptr->global_state->open_flags & OPEN_FILE_LOCK_MEMORY)
    {
        // intentionally returning the error code & rc from the lock_memory call
        rc = rvn_lock_memory(handle_ptr, *mem, size, detailed_error_code);
        if (rc != SUCCESS)
        {
            goto Error;
        }
    }

    return SUCCESS;

Error:
    *detailed_error_code = errno;
    if (*mem != NULL && *mem != MAP_FAILED)
    {
        munmap(*mem, size);
        *mem = NULL;
    }
    return rc;
}

int32_t rvn_write_file_io(
    void *handle,
    struct page_to_write *buffers,
    int32_t count,
    int32_t *detailed_error_code)
{
    struct handle *handle_ptr = handle;
    for (int32_t i = 0; i < count; i++)
    {
        int64_t offset = buffers[i].page_num * VORON_PAGE_SIZE;
        int64_t size = (int64_t)buffers[i].count_of_pages * VORON_PAGE_SIZE;
        int32_t rc = _pwrite(handle_ptr->file_fd, buffers[i].ptr, size, offset, detailed_error_code);
        if (rc != SUCCESS)
            return rc;
    }
    _mark_dirty_pages(handle, buffers, count);
    return SUCCESS;
}


/* Queues a read of the range into the page cache on the prefetch ring the file is registered with (io_uring, or its
   posix_fadvise thread where io_uring is not allowed); the caller never waits. The kernel reads at most
   max(io_pages, ra_pages) of a WILLNEED request and silently drops the rest, so a range goes out in requests of the
   device's size. Returns 1 when the whole range was queued, 0 when part of it was dropped (the queue is full) or the
   file is not registered. */
EXPORT int32_t
rvn_pager_prefetch(void *handle, int64_t offset, int64_t length)
{
    struct handle *handle_ptr = handle;
    if (handle_ptr == NULL || length <= 0)
        return 0;
#if __APPLE__
    return 0; // no posix_fadvise
#else
    void *ring = handle_ptr->global_state->prefetch_ring;
    if (ring == NULL)
        return 0;
    return rvn_prefetch_enqueue(ring, handle_ptr->global_state->prefetch_ticket, offset, length,
                                handle_ptr->global_state->prefetch_request_size);
#endif
}

/* Starts reading the pages not in the page cache, without waiting; returns them at the front of offsets */
EXPORT int32_t
rvn_pager_start_reads(void *handle, int64_t *offsets, int32_t count)
{
    struct handle *handle_ptr = handle;
    if (handle_ptr == NULL || offsets == NULL || count <= 0)
        return 0;
#if __APPLE__
    return 0;
#else
    return rvn_prefetch_start_reads(handle_ptr->file_fd, offsets, count);
#endif
}

/* Starts reading the range into the page cache, without waiting, in requests of the device's size */
EXPORT int32_t
rvn_pager_will_need(void *handle, int64_t offset, int64_t length)
{
    struct handle *handle_ptr = handle;
    if (handle_ptr == NULL || length <= 0)
        return 0;
#if __APPLE__
    return 0;
#else
    int64_t request_size = handle_ptr->global_state->prefetch_request_size;
    for (int64_t end = offset + length; offset < end; offset += request_size)
        (void)posix_fadvise(handle_ptr->file_fd, (off_t)offset, (off_t)rvn_min(request_size, end - offset), POSIX_FADV_WILLNEED);
    return 1;
#endif
}

EXPORT int32_t
rvn_pager_get_prefetch_info(void *handle, struct rvn_pager_prefetch_info *info)
{
    struct handle *handle_ptr = handle;
    info->request_size = handle_ptr == NULL ? DEFAULT_PREFETCH_REQUEST_SIZE : handle_ptr->global_state->prefetch_request_size;
    info->ticket = handle_ptr == NULL ? -1 : handle_ptr->global_state->prefetch_ticket;
    return SUCCESS;
}
