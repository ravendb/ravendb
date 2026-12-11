#ifndef RVN_H
#define RVN_H

#if !defined(_MSC_VER) 

#define EXPORT __attribute__((visibility("default")))
#define PRIVATE __attribute__((visibility("hidden")))

#else


#define EXPORT __declspec(dllexport)
#define PRIVATE 
#endif

#include <stdint.h>

typedef int32_t bool;
#define true 1
#define false 0

#define rvn_max(x, y) (((x) >= (y)) ? (x) : (y))
#define rvn_min(x, y) (((x) <= (y)) ? (x) : (y))

enum
{
    OPEN_FILE_NONE = 0,
    OPEN_FILE_TEMPORARY = (1 << 1),
    OPEN_FILE_READ_ONLY = (1 << 2),
    OPEN_FILE_SEQUENTIAL_SCAN = (1 << 3),
    OPEN_FILE_WRITABLE_MAP = (1 << 4),
    OPEN_FILE_ENCRYPTED = (1 << 5),
    OPEN_FILE_LOCK_MEMORY = (1 << 6),
    OPEN_FILE_DO_NOT_CONSIDER_MEMORY_LOCK_FAILURE_AS_CATASTROPHIC_ERROR = (1 << 7),
    OPEN_FILE_COPY_ON_WRITE = (1 << 8),
    OPEN_FILE_DO_NOT_MAP = (1<<9),
    OPEN_FILE_RANDOM_ACCESS = (1<<10),
    OPEN_FILE_PREFETCH = (1<<11),
    OPEN_FILE_ANONYMOUS = (1<<12),
    OPEN_FILE_DATA_FILE = (1<<13)
};

enum
{
    PAGER_STATUS_SPARSE = (1<<1),
    PAGER_STATUS_SPARSE_NOT_SUPPORTED = (1<<2),
};


#define ALLOCATION_GRANULARITY (64*1024)

#define VORON_PAGE_SIZE (8192)

struct SYSTEM_INFORMATION
{
    int32_t page_size;
    int32_t prefetch_status;
    int32_t voron_page_size;
    /* can_prefetch => prefetch_status == true */
};

struct RVN_RANGE_LIST
{
    void *virtual_address;
    size_t number_of_bytes;
    size_t request_size; /* the largest WILLNEED request the device reads whole (0: one request) */
};

typedef void (*MemoryLockCallback)(int64_t size, char* filename);
typedef bool (*RecoveryMemoryLockFailureCallback)(int64_t size, char* filename);


struct page_to_write
{
    int64_t page_num;
    int32_t count_of_pages;
    void* ptr;
};

struct journal_entry
{
    void* base;
    int64_t number_of_4kbs;
};

typedef int32_t (*rvn_writer)(
    void* handle,
    struct page_to_write *buffers,
    int32_t count,
    int32_t *detailed_error_code
);

typedef enum rvn_write_mode
{
    rvn_mode_default,
    rvn_write_mode_vectored_file_io,
    rvn_write_mode_file_io,
    rvn_write_mode_io_ring,
    rvn_write_mode_mmap,
} rvn_write_mode;

typedef enum rvn_configuration_version
{
    none,
    current
} rvn_configuration_version;

struct rvn_configuration
{
    rvn_configuration_version version;
    int32_t pal_version;
    int32_t io_ring_queue_size;
    rvn_write_mode write_mode;
    bool low_priority_io;

    MemoryLockCallback memoryLockCallback;
    RecoveryMemoryLockFailureCallback recoveryMemoryLockFailureCallback;

    int32_t io_ring_max_files;
};

EXPORT int32_t
rvn_io_ring_limit_files_for_testing(int32_t max);

EXPORT
int32_t rvn_startup_configure(struct rvn_configuration *cfg, int32_t *detailed_error_code);

EXPORT
rvn_writer rvn_get_writer(void* handle);

EXPORT
int32_t rvn_pager_get_file_handle(
    void *handle,
    void** file_handle,
    int32_t* detailed_error_code);

EXPORT
int32_t rvn_unmap_memory(
    void *handle,
    void* mem,
    int64_t size,
    int32_t *detailed_error_code);

EXPORT
int32_t rvn_map_memory(void* handle,
    int64_t offset,
    int64_t size,
    void** mem,
    int32_t *detailed_error_code);

EXPORT int32_t
rvn_init_pager(const char* filename,
    int64_t initial_file_size,
    int32_t open_flags,
    void* prefetch_ring,
    void** handle,
    void** memory,
    void** writable_memory,
    int64_t *memory_size,
    int32_t* detailed_error_code);

/* A pager over memory that has no file on disk (memfd on Linux, unlinked POSIX shared memory on macOS,
   a page-file section on Windows). The object is created at max_size, a pager maps and commits only its
   own size, and rvn_increase_pager_size commits more up to max_size. */
EXPORT int32_t
rvn_init_anonymous_pager(const char* name,
    int64_t initial_size,
    int64_t max_size,
    int32_t open_flags,
    void** handle,
    void** memory,
    void** writable_memory,
    int64_t *memory_size,
    int32_t* detailed_error_code);

EXPORT int32_t
rvn_increase_pager_size(void* handle,
    int64_t new_length,
    void** new_handle,
    void** memory,
    void **writable_memory,
    int64_t* memory_size,
    int32_t* detailed_error_code);

EXPORT int32_t
rvn_pager_prefetch(void *handle,
    int64_t offset,
    int64_t length);

struct rvn_pager_prefetch_info
{
    int64_t request_size;
    int64_t ticket;
};

EXPORT int32_t
rvn_pager_get_prefetch_info(void *handle,
    struct rvn_pager_prefetch_info *info);

EXPORT int32_t
rvn_pager_will_need(void *handle,
    int64_t offset,
    int64_t length);

EXPORT int32_t
rvn_pager_start_reads(void *handle,
    int64_t *offsets,
    int32_t count);

typedef void (*rvn_reads_done)(void *context, const uint32_t *groups, int32_t count);

EXPORT int32_t
rvn_prefetch_ring_create(int32_t ring_entries, int32_t max_files, int32_t queue_size, int32_t max_groups,
    rvn_reads_done on_reads_done, void *on_reads_done_context, void **ring, int32_t *detailed_error_code);

EXPORT int32_t
rvn_prefetch_ring_destroy(void *ring, int32_t *detailed_error_code);

EXPORT int32_t
rvn_prefetch_ring_read_pages(void *ring, int64_t ticket, const int64_t *offsets, int32_t count, uint32_t group);

struct rvn_prefetch_ring_stats
{
    int64_t submitted;
    int64_t dropped_full;
    int64_t dropped_stale;
    int64_t failed;
    int64_t read_groups;
    int64_t reads;
    int64_t uses_io_uring;
};

EXPORT int32_t
rvn_prefetch_ring_stats(void *ring, struct rvn_prefetch_ring_stats *stats);

EXPORT int32_t
rvn_prefetch_ring_fail_submits(void *ring, int32_t count, int32_t error, int32_t give_up_ms);

EXPORT int32_t
rvn_close_pager(
    void *handle,
    int32_t* detailed_error_code);


EXPORT int32_t
rvn_sync_pager(void* handle,
    int32_t* detailed_error_code);

struct rvn_writeback_stats
{
    int64_t bytes_written;
    int64_t ranges_written;
    int64_t set_bits_remaining;
    int64_t total_wait_ticks;
    int64_t max_range_wait_ticks;
    int64_t bytes_skipped;
    int64_t pages_deferred_hot; 
};

/* Walks the pager's dirty pages and pushes the corresponding ranges to the device as a pipelined stream:
    Blocking; returns once all dirty ranges have been pushed AND completed.
   pipeline_depth == 0 is trickle mode: initiate the writeback without waiting (background work).
   Contiguous dirty runs shorter than min_write_size_bytes are left to the kernel's writeback (0 = no minimum).
   Any failure *must* be treated as catastrophic, see fsync-gate*/
EXPORT int32_t
rvn_pager_writeback_dirty(void* handle,
    int32_t pipeline_depth,
    int32_t block_size_bytes,
    int32_t min_write_size_bytes,
    struct rvn_writeback_stats* stats,
    int32_t* detailed_error_code);

EXPORT int32_t
rvn_pager_reset_dirty_tracking(void* handle,
    int64_t* reset_pages,
    int32_t* detailed_error_code);

/* st_dev on posix, volume serial number on windows - groups pagers that share
   a physical device so the caller can budget writeback per device. */
EXPORT int32_t
rvn_pager_get_device_id(void* handle,
    uint64_t* device_id,
    int32_t* detailed_error_code);

EXPORT int32_t
rvn_pager_set_sparse_region(void* handle,
    int64_t offset,
    int64_t size,
    int32_t* detailed_error_code);

EXPORT int32_t
rvn_pager_get_next_sparse_region(void* handle,
    int64_t offset,
    int64_t* start,
    int64_t* size,
    int32_t* detailed_error_code);

EXPORT int32_t
rvn_pager_get_file_size(void* handle,
    int64_t* total_size,
    int64_t* phyiscal_size,
    int32_t* detailed_error_code);


EXPORT uint64_t
rvn_get_current_thread_id(void);

EXPORT int32_t
rvn_write_header(const char *path, void *header, int32_t size, int32_t *detailed_error_code);

EXPORT int32_t
rvn_get_error_string(int32_t error, char *buf, int32_t buf_size, int32_t *special_errno_flags);

EXPORT int32_t
rvn_get_error_meaning(int32_t error);

EXPORT int32_t
rvn_get_system_information(struct SYSTEM_INFORMATION *sys_info, int32_t *detailed_error_code);


EXPORT int32_t
rvn_prefetch_ranges(struct RVN_RANGE_LIST *range_list, int32_t count, int32_t *detailed_error_code);


EXPORT int32_t
rvn_open_journal_for_writes(const char *file_name, int32_t transaction_mode, int64_t initial_file_size, int32_t durability_support, void **handle, int64_t *actual_size, int32_t *detailed_error_code);

EXPORT int32_t
rvn_close_journal(void* handle, int32_t* detailed_error_code);

EXPORT int32_t
rvn_create_journal_write_context(void** context, int32_t* detailed_error_code);

EXPORT int32_t
rvn_free_journal_write_context(void* context, int32_t* detailed_error_code);

EXPORT int32_t
rvn_write_journal(void* handle, void* context, struct journal_entry* buffer, int64_t count_of_entries, int64_t offset, int32_t* detailed_error_code);

EXPORT int32_t 
rvn_hard_link_non_durable(const char *src, const char *dst, int32_t *detailed_error_code);

EXPORT int32_t
rvn_move_file_durable(const char *src, const char *dst, int32_t *detailed_error_code);

/* asked before each chunk of zeroing. Returns how many milliseconds to wait before asking again:
   0 - keep going, write the next chunk now
  <0 - abort the zeroing, leaving the file partially zeroed (*zeroed_bytes says how far it got)
  >0 - sleep that long, then ask again
   All pacing policy (activity detection, stall budgets) lives with the caller. */
typedef int32_t (*rvn_zeroing_pacing)(void *state);

/* This fills the journal file with zeroes, to avoid file system costs during future writes (which fallocate doesn't solve).
   Problem is that this also takes I/O bandwidth, and we *don't* want to stall the real journal writes. Therefor, we fill
   the file in chunks, and ask the pacing callback between chunks.
*/
EXPORT int32_t
rvn_create_zeroed_file(const char *path, int64_t size,
                       rvn_zeroing_pacing pacing, void *pacing_state,
                       int64_t *zeroed_bytes, int32_t *detailed_error_code);

EXPORT int32_t 
rvn_ensure_hard_link_non_durable(const char *src, const char *dst, int32_t *detailed_error_code);

EXPORT int32_t
rvn_is_same_hard_link(const char *src, const char *dst, char *is_same, int32_t *detailed_error_code);

EXPORT int32_t
rvn_is_hard_link(const char *path, char *is_hard_link, int32_t *detailed_error_code);

EXPORT int32_t
rvn_open_journal_for_reads(const char *file_name, void **handle, int32_t *detailed_error_code);

EXPORT int32_t
rvn_read_journal(void* handle, void* buffer, int64_t required_size, int64_t offset, int64_t* actual_size, int32_t* detailed_error_code);

EXPORT int32_t
rvn_truncate_journal(void* handle, int64_t size, int32_t* detailed_error_code);

EXPORT int32_t
rvn_discard_virtual_memory(void* address, int64_t size, int32_t* detailed_error_code);

EXPORT int32_t
rvn_test_storage_durability(const char *temp_file_name, int32_t *detailed_error_code);

EXPORT int32_t
rvn_get_path_disk_space(const char * path, uint64_t* total_free_bytes, uint64_t* total_size_bytes, int32_t* detailed_error_code);

/* For internal use: */
PRIVATE int64_t
_nearest_size_to_page_size(int64_t orig_size, int64_t sys_page_size);

EXPORT int32_t
rvn_sync_directories(void* handle, char** folders, int32_t count, int32_t *detailed_error_code);

EXPORT int32_t
rvn_mmap_anonymous(void** address, uint64_t size, int32_t *detailed_error_code);

EXPORT int32_t
rvn_mumap_anonymous(void* address,  uint64_t size, int32_t *detailed_error_code);

#endif
