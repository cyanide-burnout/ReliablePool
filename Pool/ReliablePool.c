#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <endian.h>
#include <limits.h>
#include <malloc.h>
#include <string.h>
#include <unistd.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/syscall.h>
#include <linux/futex.h>

#include "ReliablePool.h"

#define GRANULARITY    1024
#define RESET_TIMEOUT  1     // Seconds

#define FORMAT_UNKNOWN  0
#define FORMAT_VALID    1
#define FORMAT_EMPTY    2

#define NEXT_PENDING  UINT64_MAX  // The block waits for the recovery, a real link never has this value

#define COUNT_CLAIMED  UINT32_MAX  // The last reference is gone, the block is being released or freed

// The member at the lower address of a pair takes the low half of the combined word on a little-endian machine
// and the high half on a big-endian one. It is lock in the header of the memory and tag in a block

#if __BYTE_ORDER == __LITTLE_ENDIAN
#define MEMORY_LOCK_SHIFT  0
#define MEMORY_TAG_SHIFT   32
#define BLOCK_TAG_SHIFT    0
#define BLOCK_COUNT_SHIFT  32
#else
#define MEMORY_LOCK_SHIFT  32
#define MEMORY_TAG_SHIFT   0
#define BLOCK_TAG_SHIFT    32
#define BLOCK_COUNT_SHIFT  0
#endif

// Every change of lock depends on tag, so the pair is always accessed as one 64-bit word.
// Only the kernel reads lock alone, as a futex word

#define MEMORY_LOCK_WORD(memory)      ((ATOMIC(uint64_t)*)&(memory)->lock)
#define MEMORY_LOCK_VALUE(lock, tag)  (((uint64_t)(lock) << MEMORY_LOCK_SHIFT) | ((uint64_t)(tag) << MEMORY_TAG_SHIFT))

// tag of a block changes each time the block returns to the free list, so an exchange of the pair fails
// when the block has got another owner in between

#define BLOCK_COUNT_WORD(block)        ((ATOMIC(uint64_t)*)&(block)->tag)
#define BLOCK_COUNT_VALUE(count, tag)  (((uint64_t)(tag) << BLOCK_TAG_SHIFT) | ((uint64_t)(count) << BLOCK_COUNT_SHIFT))

_Static_assert((offsetof(struct ReliableBlock, tag)    % sizeof(uint64_t))      == 0, "ReliableBlock.tag must be 64-bit aligned");
_Static_assert((offsetof(struct ReliableBlock, next)   % sizeof(uint64_t))      == 0, "ReliableBlock.next must be 64-bit aligned");
_Static_assert((offsetof(struct ReliableBlock, mark)   % sizeof(uint64_t))      == 0, "ReliableBlock.mark must be 64-bit aligned");
_Static_assert((offsetof(struct ReliableBlock, data)   % __BIGGEST_ALIGNMENT__) == 0, "ReliableBlock.data must be aligned to __BIGGEST_ALIGNMENT__");
_Static_assert((offsetof(struct ReliableMemory, floor) % sizeof(uint64_t))      == 0, "ReliableMemory.floor must be 64-bit aligned");
_Static_assert((offsetof(struct ReliableMemory, free)  % sizeof(uint64_t))      == 0, "ReliableMemory.free must be 64-bit aligned");
_Static_assert((offsetof(struct ReliableMemory, lock)  % sizeof(uint64_t))      == 0, "ReliableMemory.lock must be 64-bit aligned");
_Static_assert((offsetof(struct ReliableMemory, data)  % __BIGGEST_ALIGNMENT__) == 0, "ReliableMemory.data must be aligned to __BIGGEST_ALIGNMENT__");

_Static_assert(offsetof(struct ReliableMemory, tag) == (offsetof(struct ReliableMemory, lock) + sizeof(uint32_t)), "ReliableMemory.lock and tag must be adjacent");
_Static_assert(offsetof(struct ReliableBlock, count) == (offsetof(struct ReliableBlock, tag) + sizeof(uint32_t)),  "ReliableBlock.tag and count must be adjacent");
_Static_assert(__atomic_always_lock_free(sizeof(uint64_t), 0),                                                     "Pairs must be lock-free");

static inline int AcquireBlock(struct ReliableBlock* block, uint32_t tag, int any)
{
  uint64_t value;
  uint32_t count;

  value = atomic_load_explicit(BLOCK_COUNT_WORD(block), memory_order_acquire);
  count = (uint32_t)(value >> BLOCK_COUNT_SHIFT);

  // The tag and the count are checked and taken by one exchange: a reference to another block that has got the same place can't be taken

  while ((count != 0)             &&
         (count != COUNT_CLAIMED) &&
         ((any != 0) ||
          (tag == (uint32_t)(value >> BLOCK_TAG_SHIFT))))
  {
    if (atomic_compare_exchange_weak_explicit(BLOCK_COUNT_WORD(block), &value, value + BLOCK_COUNT_VALUE(1, 0), memory_order_acq_rel, memory_order_acquire))
    {
      // The block stays the same while it has references
      return 0;
    }

    count = (uint32_t)(value >> BLOCK_COUNT_SHIFT);
  }

  return -1;
}

static inline int AcquireIdleBlock(struct ReliableBlock* block)
{
  uint64_t value;

  value = atomic_load_explicit(BLOCK_COUNT_WORD(block), memory_order_acquire);

  // The block may have no references, so only its type tells it from a free one, and the tag tells that it is the same block

  while (((uint32_t)(value >> BLOCK_COUNT_SHIFT) != COUNT_CLAIMED) &&
         (atomic_load_explicit(&block->type, memory_order_acquire) != RELIABLE_TYPE_FREE))
    if (atomic_compare_exchange_weak_explicit(BLOCK_COUNT_WORD(block), &value, value + BLOCK_COUNT_VALUE(1, 0), memory_order_acq_rel, memory_order_acquire))
      return 0;

  return -1;
}

static inline int ReleaseBlock(struct ReliableBlock* block)
{
  uint32_t value;

  value = atomic_load_explicit(&block->count, memory_order_acquire);

  // The last reference turns into a claim: nobody can attach, recover or free the block until its count becomes zero

  while ((value != 0) &&
         (value != COUNT_CLAIMED))
    if (atomic_compare_exchange_weak_explicit(&block->count, &value, (value == 1) ? COUNT_CLAIMED : (value - 1), memory_order_acq_rel, memory_order_acquire))
      return value == 1;

  return 0;
}

static inline void ClearBlock(struct ReliableBlock* block)
{
  uint32_t tag;

  uuid_clear(block->identifier);
  atomic_store_explicit(&block->hint,    0, memory_order_relaxed);
  atomic_store_explicit(&block->mark,    0, memory_order_relaxed);
  atomic_store_explicit(&block->control, 0, memory_order_relaxed);

  // The claim is dropped together with the change of the tag: with the same tag an exchange prepared before the claim would succeed
  tag = atomic_load_explicit(&block->tag, memory_order_relaxed);
  atomic_store_explicit(BLOCK_COUNT_WORD(block), BLOCK_COUNT_VALUE(0, tag + 1), memory_order_release);
}

static inline int CheckMemoryTag(struct ReliablePool* pool, struct ReliableMemory* memory)
{
  uint64_t value;

  value = atomic_load_explicit(MEMORY_LOCK_WORD(memory), memory_order_acquire);

  // A reset under way counts as well, it voids all references in any case
  return -((value & MEMORY_LOCK_VALUE(RELIABLE_LOCK_RESET, UINT32_MAX)) != MEMORY_LOCK_VALUE(0, pool->tag));
}

static inline int LockMemory(struct ReliablePool* pool, struct ReliableMemory* memory)
{
  uint64_t value;

  value = atomic_load_explicit(MEMORY_LOCK_WORD(memory), memory_order_relaxed);

  // The tag and the lock are checked and taken by one exchange, so a reset either waits for this user or refuses it

  while ((value & MEMORY_LOCK_VALUE(RELIABLE_LOCK_RESET, UINT32_MAX)) == MEMORY_LOCK_VALUE(0, pool->tag))
    if (atomic_compare_exchange_weak_explicit(MEMORY_LOCK_WORD(memory), &value, value + MEMORY_LOCK_VALUE(RELIABLE_LOCK_USER, 0), memory_order_acquire, memory_order_relaxed))
      return 0;

  return -1;
}

static inline void UnlockMemory(struct ReliablePool* pool, struct ReliableMemory* memory)
{
  uint64_t value;
  uint32_t lock;

  value = atomic_load_explicit(MEMORY_LOCK_WORD(memory), memory_order_relaxed);

  // A reset that did not wait for this user has dropped its lock together with the old tag

  while ((value & MEMORY_LOCK_VALUE(0, UINT32_MAX)) == MEMORY_LOCK_VALUE(0, pool->tag))
  {
    if (atomic_compare_exchange_weak_explicit(MEMORY_LOCK_WORD(memory), &value, value - MEMORY_LOCK_VALUE(RELIABLE_LOCK_USER, 0), memory_order_release, memory_order_relaxed))
    {
      lock = (uint32_t)(value >> MEMORY_LOCK_SHIFT) - RELIABLE_LOCK_USER;

      if ((lock & RELIABLE_LOCK_RESET) &&
          (lock < RELIABLE_LOCK_USER))
      {
        // The last user wakes the reset up, it may belong to another process, so the futex is not private
        syscall(SYS_futex, (uint32_t*)&memory->lock, FUTEX_WAKE, INT_MAX, NULL, NULL, 0);
      }

      return;
    }
  }
}

static uint32_t BeginReset(struct ReliableMemory* memory)
{
  struct timespec threshold;
  uint64_t value;
  uint32_t lock;
  uint32_t tag;

  clock_gettime(CLOCK_MONOTONIC, &threshold);
  threshold.tv_sec += RESET_TIMEOUT;

  // No new users from now on, the ones inside are to be waited for. A process that died inside leaves its lock forever,
  // it does no harm any more, so the wait is limited. A reset that died leaves its bits to the next one

  value = atomic_fetch_or_explicit(MEMORY_LOCK_WORD(memory), MEMORY_LOCK_VALUE(RELIABLE_LOCK_RESET, 0), memory_order_acquire);
  lock  = (uint32_t)(value >> MEMORY_LOCK_SHIFT) | RELIABLE_LOCK_RESET;
  tag   = (uint32_t)(value >> MEMORY_TAG_SHIFT) + 1;

  while ((lock >= RELIABLE_LOCK_USER) &&
         ((syscall(SYS_futex, (uint32_t*)&memory->lock, FUTEX_WAIT_BITSET, lock, &threshold, NULL, FUTEX_BITSET_MATCH_ANY) == 0) ||
          (errno == EAGAIN) ||
          (errno == EINTR)))
  {
    value = atomic_load_explicit(MEMORY_LOCK_WORD(memory), memory_order_acquire);
    lock  = (uint32_t)(value >> MEMORY_LOCK_SHIFT);
  }

  // All references taken before become invalid here, before any change of blocks
  atomic_store_explicit(MEMORY_LOCK_WORD(memory), MEMORY_LOCK_VALUE(RELIABLE_LOCK_BUILD, tag), memory_order_seq_cst);

  return tag;
}

static inline void FinishReset(struct ReliableMemory* memory)
{
  atomic_fetch_and_explicit(MEMORY_LOCK_WORD(memory), ~MEMORY_LOCK_VALUE(RELIABLE_LOCK_BUILD, 0), memory_order_release);
}

static inline uint32_t ClaimEmptyMemory(struct ReliableMemory* memory)
{
  uint64_t value;

  value = 0;

  // The creation counts as a user, so a reset by the owner waits for its end. Returns the tag or zero when the memory is taken already
  return atomic_compare_exchange_strong_explicit(MEMORY_LOCK_WORD(memory), &value, MEMORY_LOCK_VALUE(RELIABLE_LOCK_USER | RELIABLE_LOCK_BUILD, 1), memory_order_acq_rel, memory_order_relaxed);
}

static inline uint32_t GetMemoryTag(struct ReliableMemory* memory)
{
  uint64_t value;

  value = atomic_load_explicit(MEMORY_LOCK_WORD(memory), memory_order_acquire);

  // Blocks of a pool under reset still hold counts of the previous owners, and they are about to be dropped.
  // Such a pool gets the previous tag, it is stale from the beginning and has to be opened again

  return (uint32_t)(value >> MEMORY_TAG_SHIFT) - ((value & MEMORY_LOCK_VALUE(RELIABLE_LOCK_BUILD, 0)) != 0);
}

static inline void PushFreeBlockRange(struct ReliableMemory* memory, struct ReliableBlock* first, struct ReliableBlock* last)
{
  uint64_t current;
  uint64_t next;

  // The blocks from first to last are linked already, only the link of the last one is set here
  next = ((uint64_t)atomic_fetch_add_explicit(&first->tag, 1, memory_order_relaxed) << 32) | first->number;

  do
  {
    current = atomic_load_explicit(&memory->free, memory_order_relaxed);
    atomic_store_explicit(&last->next, current, memory_order_relaxed);
  }
  while (!atomic_compare_exchange_weak_explicit(&memory->free, &current, next, memory_order_release, memory_order_relaxed));
}

static inline void PushFreeBlock(struct ReliableMemory* memory, struct ReliableBlock* block)
{
  PushFreeBlockRange(memory, block, block);
}

static inline int CheckShareCapacity(struct ReliableShare* share, uint32_t number)
{
  struct ReliableMemory* memory;
  uint32_t length;

  memory = share->memory;
  length = (uint32_t)((share->size - offsetof(struct ReliableMemory, data)) / memory->size);

  return -((number != UINT32_MAX) && (number >= length));
}

static inline int PopFreeBlock(struct ReliableShare* share, struct ReliableBlock** result)
{
  uint64_t next;
  uint64_t current;
  uint32_t number;
  struct ReliableBlock* block;
  struct ReliableMemory* memory;

  memory = share->memory;

  do
  {
    current = atomic_load_explicit(&memory->free, memory_order_acquire);
    number  = (uint32_t)current;

    if (number == UINT32_MAX)
    {
      *result = NULL;
      return 0;
    }

    if (CheckShareCapacity(share, number) < 0)
    {
      *result = NULL;
      return -1;
    }

    block = (struct ReliableBlock*)(memory->data + (size_t)memory->size * (size_t)number);
    next  = atomic_load_explicit(&block->next, memory_order_relaxed);
  }
  while (!atomic_compare_exchange_weak_explicit(&memory->free, &current, next, memory_order_acq_rel, memory_order_relaxed));

  *result = block;
  return 0;
}

static inline int ExtendFile(int handle, off_t length)
{
  int result;

  // Unlike ftruncate() it never makes the file shorter when another process has extended it further.
  // Only the last byte is requested, so the file stays sparse, and its data stays as it is

  do result = fallocate(handle, 0, length - 1, 1);
  while ((result < 0) && (errno == EINTR));

  if ((result < 0) && (errno == EOPNOTSUPP))
  {
    // The file system has no fallocate()
    do result = ftruncate(handle, length);
    while ((result < 0) && (errno == EINTR));
  }

  return result;
}

static int LockFileWrite(int handle)
{
  struct flock lock;
  int result;

  memset(&lock, 0, sizeof(struct flock));

  lock.l_type   = F_WRLCK;
  lock.l_whence = SEEK_SET;

  do result = fcntl(handle, F_OFD_SETLKW, &lock);
  while ((result < 0) && (errno == EINTR));

  return result;
}

static int LockFileRead(int handle)
{
  struct flock lock;
  int result;

  memset(&lock, 0, sizeof(struct flock));

  lock.l_type   = F_RDLCK;
  lock.l_whence = SEEK_SET;

  do result = fcntl(handle, F_OFD_SETLKW, &lock);
  while ((result < 0) && (errno == EINTR));

  return result;
}

static int UnlockFile(int handle)
{
  struct flock lock;
  int result;

  memset(&lock, 0, sizeof(struct flock));

  lock.l_type   = F_UNLCK;
  lock.l_whence = SEEK_SET;

  do result = fcntl(handle, F_OFD_SETLK, &lock);
  while ((result < 0) && (errno == EINTR));

  return result;
}

static void ReleaseShare(struct ReliablePool* pool, struct ReliableShare* share, uint64_t weight)
{
  uint64_t result;

  result = atomic_fetch_sub_explicit(&share->weight, weight, memory_order_acq_rel) - weight;

  if ((result <  RELIABLE_WEIGHT_STRONG) &&
      (weight == RELIABLE_WEIGHT_STRONG) &&
      (pool   != NULL))
  {
    // Call monitor only when the last RELIABLE_WEIGHT_STRONG is released
    CallReliableMonitor(RELIABLE_MONITOR_SHARE_DESTROY, pool, share, NULL);
  }

  if (result == 0ULL)
  {
    munmap(share->memory, share->size);
    free(share);
  }
}

static void ReleasePool(struct ReliablePool* pool)
{
  if (atomic_fetch_sub_explicit(&pool->count, 1, memory_order_acq_rel) == 1)
  {
    ReleaseShare(NULL, pool->share, RELIABLE_WEIGHT_STRONG);
    pthread_rwlock_destroy(&pool->lock);
    close(pool->handle);
    free(pool);
  }
}

static inline int CheckMemoryHeader(const struct ReliableMemory* memory, const char* name, size_t length)
{
  return -((memory->size  != length)                ||
           (memory->magic != RELIABLE_MEMORY_MAGIC) ||
           (strncmp(memory->name, name, RELIABLE_MEMORY_NAME_LENGTH) != 0));
}

static int CheckMemoryFormat(int handle, const char* name, size_t length)
{
  static const struct ReliableMemory empty;

  struct ReliableMemory memory;
  ssize_t result;

  memset(&memory, 0, sizeof(struct ReliableMemory));

  do result = pread(handle, &memory, sizeof(struct ReliableMemory), 0);
  while ((result < 0) && (errno == EINTR));

  return
    (result < 0)                                                  ? -1             :  // The content is not known, it must not be replaced
    (memcmp(&memory, &empty, sizeof(struct ReliableMemory)) == 0) ? FORMAT_EMPTY   :  // No file yet or a creation has failed before the header
    (CheckMemoryHeader(&memory, name, length) == 0)               ? FORMAT_VALID   :
                                                                    FORMAT_UNKNOWN;
}

static struct ReliableMemory* MakeMapping(int handle, struct ReliableMemory* memory, size_t* size)
{
  struct stat status;

  // Another process could expand the pool after its size was read, a reset excludes that from its beginning.
  // On a failure the reset stays unfinished, the next one continues it

  munmap(memory, *size);

  if ((fstat(handle, &status) < 0) ||
      ((memory = (struct ReliableMemory*)mmap(NULL, status.st_size, PROT_READ | PROT_WRITE, MAP_SHARED, handle, 0)) == MAP_FAILED))
  {
    // An error occurred
    return NULL;
  }

  *size = status.st_size;
  return memory;
}

static struct ReliablePool* CreateNewMemory(int handle, const char* name, size_t size, size_t length, size_t grain, uint32_t flags, struct ReliableMonitor* monitor)
{
  uint32_t tag;
  uint32_t number;
  struct ReliablePool* pool;
  struct ReliableShare* share;
  struct ReliableBlock* block;
  struct ReliableMemory* memory;

  // The file is never made shorter: processes that still have it mapped would get SIGBUS
  size   = (size < grain) ? grain : size;
  pool   = (struct ReliablePool*)calloc(1, sizeof(struct ReliablePool));
  share  = (struct ReliableShare*)calloc(1, sizeof(struct ReliableShare));

  if ((pool  == NULL) ||
      (share == NULL) ||
      (ExtendFile(handle, size) < 0) ||
      ((memory = mmap(NULL, size, PROT_READ | PROT_WRITE, MAP_SHARED, handle, 0)) == MAP_FAILED))
  {
    free(pool);
    free(share);
    return NULL;
  }

  // The file might hold a pool of another format, still opened by other processes.
  // The tag and the lock stay as they are, the reset holds them

  if (flags & RELIABLE_FLAG_RESET)
  {
    // The owner may replace anything, and nothing of the old pool may be left at the end of the file
    tag = BeginReset(memory);

    if ((memory = MakeMapping(handle, memory, &size)) == NULL)
    {
      free(pool);
      free(share);
      return NULL;
    }
  }
  else if ((tag = ClaimEmptyMemory(memory)) == 0)
  {
    // Another process has started to create the pool first
    munmap(memory, size);
    free(pool);
    free(share);
    errno = EALREADY;
    return NULL;
  }

  // The size of a block never becomes zero: a process with the old pool may divide by it before it finds out that the pool is stale

  number        = (size - sizeof(struct ReliableMemory)) / length;
  memory->magic = 0;
  memory->flags = 0;
  memory->size  = length;

  memset(memory->reserved, 0, sizeof(struct ReliableMemory) - offsetof(struct ReliableMemory, reserved));

  atomic_store_explicit(&memory->floor, 0, memory_order_relaxed);
  atomic_store_explicit(&memory->length, number, memory_order_relaxed);
  atomic_store_explicit(&memory->free, (uint64_t)UINT32_MAX, memory_order_relaxed);
  strncpy(memory->name, name, RELIABLE_MEMORY_NAME_LENGTH);

  pool->share   = share;
  pool->handle  = handle;
  pool->grain   = grain;
  pool->tag     = tag;
  share->memory = memory;
  share->size   = size;

  pthread_rwlock_init(&pool->lock, NULL);

  atomic_store_explicit(&pool->monitor, monitor,                memory_order_relaxed);
  atomic_store_explicit(&pool->count,   1,                      memory_order_relaxed);
  atomic_store_explicit(&share->weight, RELIABLE_WEIGHT_STRONG, memory_order_relaxed);

  while ((number --) > 0)
  {
    block = (struct ReliableBlock*)(memory->data + (size_t)memory->size * (size_t)number);
    memset(block, 0, memory->size);
    block->number = number;
    PushFreeBlock(memory, block);
  }

  // The magic is written last: a partially initialized file will not pass UseExistingMemory
  memory->magic = RELIABLE_MEMORY_MAGIC;
  FinishReset(memory);

  if (~flags & RELIABLE_FLAG_RESET)
  {
    // Taken by ClaimEmptyMemory
    UnlockMemory(pool, memory);
  }

  CallReliableMonitor(RELIABLE_MONITOR_POOL_CREATE, pool, share, NULL);
  return pool;
}

static void RecoverMemory(struct ReliablePool* pool, ReliableRecoveryFunction function, void* closure)
{
  uint32_t type;
  uint32_t number;
  uint32_t length;
  struct ReliableBlock* block;
  struct ReliableShare* share;
  struct ReliableMemory* memory;

  share  = pool->share;
  memory = share->memory;
  length = atomic_load_explicit(&memory->length, memory_order_acquire);

  // The free list is built again: a process killed in the middle of an operation leaves its block out of the list.
  // It is complete before the first call of a monitor or of the recovery function, they may allocate and release any blocks

  atomic_store_explicit(&memory->free, (uint64_t)UINT32_MAX, memory_order_release);

  for (number = 0; number < length; ++ number)
  {
    block         = (struct ReliableBlock*)(memory->data + (size_t)memory->size * (size_t)number);
    block->number = number;

    if ((function == NULL) ||
        (atomic_load_explicit(&block->type, memory_order_relaxed) != RELIABLE_TYPE_RECOVERABLE))
    {
      atomic_store_explicit(&block->type, RELIABLE_TYPE_FREE, memory_order_relaxed);
      ClearBlock(block);
      PushFreeBlock(memory, block);
      continue;
    }

    if (atomic_load_explicit(&block->mark, memory_order_relaxed) & 1ULL)
    {
      // A transfer interrupted by the crash left its lock, the copy is damaged
      atomic_fetch_or_explicit(&block->hint, 1ULL, memory_order_relaxed);
      atomic_store_explicit(&block->mark, 0ULL, memory_order_relaxed);
    }

    atomic_store_explicit(&block->next,  NEXT_PENDING, memory_order_relaxed);
    atomic_store_explicit(&block->count, 0,            memory_order_release);
  }

  CallReliableMonitor(RELIABLE_MONITOR_POOL_CREATE, pool, share, NULL);

  for (number = 0; number < length; ++ number)
  {
    block = (struct ReliableBlock*)(memory->data + (size_t)memory->size * (size_t)number);

    // A block released to the free list gets a link instead of the mark and keeps it when it is allocated again.
    // The recovery function may release any block, including the one it is called for

    if (atomic_load_explicit(&block->next, memory_order_acquire) == NEXT_PENDING)
    {
      type = (uint32_t)function(pool, block, closure);

      if (atomic_load_explicit(&block->next, memory_order_acquire) != NEXT_PENDING)
      {
        // The function has released the block to the free list itself
        continue;
      }

      if (type != RELIABLE_TYPE_FREE)
      {
        atomic_store_explicit(&block->type, type, memory_order_release);
        CallReliableMonitor(RELIABLE_MONITOR_BLOCK_RECOVER, pool, share, block);
        continue;
      }

      atomic_store_explicit(&block->type, RELIABLE_TYPE_FREE, memory_order_relaxed);
      ClearBlock(block);
      PushFreeBlock(memory, block);
    }
  }
}

static struct ReliablePool* UseExistingMemory(int handle, const char* name, size_t size, size_t length, size_t grain, uint32_t flags, struct ReliableMonitor* monitor, ReliableRecoveryFunction function, void* closure)
{
  struct ReliablePool* pool;
  struct ReliableShare* share;
  struct ReliableMemory* memory;

  if ((memory = (struct ReliableMemory*)mmap(NULL, size, PROT_READ | PROT_WRITE, MAP_SHARED, handle, 0)) == MAP_FAILED)
  {
    // An error occurred
    return NULL;
  }

  pool   = (struct ReliablePool*)calloc(1, sizeof(struct ReliablePool));
  share  = (struct ReliableShare*)calloc(1, sizeof(struct ReliableShare));

  if ((pool  == NULL) ||
      (share == NULL))
  {
    free(pool);
    free(share);
    munmap(memory, size);
    return NULL;
  }

  if (flags & RELIABLE_FLAG_RESET)
  {
    pool->tag = BeginReset(memory);

    if ((memory = MakeMapping(handle, memory, &size)) == NULL)
    {
      free(pool);
      free(share);
      return NULL;
    }
  }
  else
  {
    // The pool belongs to another process
    pool->tag = GetMemoryTag(memory);

    // The owner could replace the pool by one of another format after the check of the file. It is checked again under the tag:
    // a replacement after this point makes the pool stale

    if (CheckMemoryHeader(memory, name, length) < 0)
    {
      free(pool);
      free(share);
      munmap(memory, size);
      return NULL;
    }
  }

  pool->handle  = handle;
  pool->grain   = grain;
  pool->share   = share;
  share->memory = memory;
  share->size   = size;

  pthread_rwlock_init(&pool->lock, NULL);

  atomic_store_explicit(&pool->monitor, monitor,                memory_order_relaxed);
  atomic_store_explicit(&pool->count,   1,                      memory_order_relaxed);
  atomic_store_explicit(&share->weight, RELIABLE_WEIGHT_STRONG, memory_order_relaxed);

  if (flags & RELIABLE_FLAG_RESET)
  {
    // The pool may grow inside the recovery and get a new share, this one has to stay mapped until the end
    atomic_fetch_add_explicit(&share->weight, RELIABLE_WEIGHT_STRONG, memory_order_relaxed);
    RecoverMemory(pool, function, closure);
    FinishReset(memory);
    ReleaseShare(pool, share, RELIABLE_WEIGHT_STRONG);
  }
  else
  {
    // Blocks belong to the owner, there is nothing to recover
    CallReliableMonitor(RELIABLE_MONITOR_POOL_CREATE, pool, share, NULL);
  }

  return pool;
}

static int ExpandMemory(struct ReliablePool* pool)
{
  size_t size;
  uint32_t start;
  uint32_t length;
  uint32_t number;
  struct stat status;
  struct ReliableBlock* last;
  struct ReliableBlock* first;
  struct ReliableBlock* block;
  struct ReliableShare* share;
  struct ReliableMemory* memory;

  pthread_rwlock_wrlock(&pool->lock);

  if (LockFileWrite(pool->handle) < 0)
  {
    pthread_rwlock_unlock(&pool->lock);
    return -1;
  }

  // A reset holds the lock of the file while it waits for users, so the memory is to be locked after the file

  if (LockMemory(pool, pool->share->memory) < 0)
  {
    UnlockFile(pool->handle);
    pthread_rwlock_unlock(&pool->lock);
    return -1;
  }

  share = NULL;
  start = atomic_load_explicit(&pool->share->memory->length, memory_order_acquire);

  if ((fstat(pool->handle, &status) < 0) ||
      ((share = (struct ReliableShare*)calloc(1, sizeof(struct ReliableShare))) == NULL) ||
      (ExtendFile(pool->handle, size = status.st_size + pool->grain) < 0) ||
      ((memory = (struct ReliableMemory*)mmap(NULL, size, PROT_READ | PROT_WRITE, MAP_SHARED, pool->handle, 0)) == MAP_FAILED))
  {
    UnlockMemory(pool, pool->share->memory);
    UnlockFile(pool->handle);
    pthread_rwlock_unlock(&pool->lock);
    free(share);
    return -1;
  }

  ReleaseShare(pool, pool->share, RELIABLE_WEIGHT_STRONG);

  share->memory = memory;
  share->size   = size;
  pool->share   = share;

  // The second reference is for the monitor: another thread may replace the share before it is called
  atomic_store_explicit(&share->weight, 2 * RELIABLE_WEIGHT_STRONG, memory_order_relaxed);

  // The lock of the file does not exclude processes that share its description, so the new blocks belong to the one
  // that has changed the length. They are linked among themselves and put on the free list by one exchange.
  // A crash in between leaves them out of the list until the next reset

  length = (size - sizeof(struct ReliableMemory)) / memory->size;

  if (atomic_compare_exchange_strong_explicit(&memory->length, &start, length, memory_order_acq_rel, memory_order_relaxed))
  {
    first = NULL;
    last  = NULL;

    for (number = length; number > start; )
    {
      number --;
      block         = (struct ReliableBlock*)(memory->data + (size_t)memory->size * (size_t)number);
      block->number = number;

      if (last == NULL)
      {
        // The first block linked is the tail of the range, PushFreeBlockRange() links it to the free list
        last = block;
      }
      else
      {
        // Every other block is linked to the one that follows it
        atomic_store_explicit(&block->next, ((uint64_t)atomic_fetch_add_explicit(&first->tag, 1, memory_order_relaxed) << 32) | first->number, memory_order_relaxed);
      }

      first = block;
    }

    if (first != NULL)
    {
      // The whole range gets on the free list at once
      PushFreeBlockRange(memory, first, last);
    }
  }

  UnlockMemory(pool, memory);
  UnlockFile(pool->handle);
  pthread_rwlock_unlock(&pool->lock);

  CallReliableMonitor(RELIABLE_MONITOR_SHARE_CREATE, pool, share, NULL);
  ReleaseShare(pool, share, RELIABLE_WEIGHT_STRONG);

  return 0;
}

struct ReliablePool* CreateReliablePool(int handle, const char* name, size_t length, uint32_t flags, struct ReliableMonitor* monitor, ReliableRecoveryFunction function, void* closure)
{
  int result;
  size_t grain;
  struct stat status;
  struct ReliablePool* pool;

  pool = NULL;

  if (LockFileWrite(handle) == 0)
  {
    length += sizeof(struct ReliableBlock);
    length  = (length + __BIGGEST_ALIGNMENT__ - 1) & ~(__BIGGEST_ALIGNMENT__ - 1);
    grain   = length * GRANULARITY;
    grain   = (grain + getpagesize() - 1) & ~(getpagesize() - 1);

    do
    {
      errno  = 0;
      result = CheckMemoryFormat(handle, name, length);

      if (fstat(handle, &status) < 0)
      {
        // An error occurred
        break;
      }

      if (result == FORMAT_VALID)
      {
        // The pool is opened as it is or recovered by a reset
        pool = UseExistingMemory(handle, name, status.st_size, length, grain, flags, monitor, function, closure);
      }
      else if ((result == FORMAT_EMPTY) ||
               ((result == FORMAT_UNKNOWN) &&
                (flags & RELIABLE_FLAG_RESET)))
      {
        // Memory of another format may be in use by its owner, only a reset is allowed to replace it
        pool = CreateNewMemory(handle, name, status.st_size, length, grain, flags, monitor);
      }
    }
    while ((pool   == NULL)         &&
           (result == FORMAT_EMPTY) &&
           (errno  == EALREADY));

    if ((pool != NULL) &&
        (fstat(handle, &status) == 0))
    {
      // The file might be created by CreateNewMemory
      pool->time = status.st_ctime;
    }

    UnlockFile(handle);
  }

  return pool;
}

void ReleaseReliablePool(struct ReliablePool* pool)
{
  if (pool != NULL)
  {
    CallReliableMonitor(RELIABLE_MONITOR_POOL_RELEASE, pool, pool->share, NULL);
    ReleasePool(pool);
  }
}

int UpdateReliablePool(struct ReliablePool* pool)
{
  int result;
  struct stat status;
  struct ReliableShare* share;
  struct ReliableMemory* memory;

  pthread_rwlock_wrlock(&pool->lock);

  if (LockFileRead(pool->handle) < 0)
  {
    result = - errno;
    pthread_rwlock_unlock(&pool->lock);
    return result;
  }

  if (fstat(pool->handle, &status) < 0)
  {
    result = - errno;
    UnlockFile(pool->handle);
    pthread_rwlock_unlock(&pool->lock);
    return result;
  }

  if ((share = pool->share) &&
      (share->size >= (size_t)status.st_size))
  {
    UnlockFile(pool->handle);
    pthread_rwlock_unlock(&pool->lock);
    return 0;
  }

  if (((share  = (struct ReliableShare*)calloc(1, sizeof(struct ReliableShare)))                                          == NULL) ||
      ((memory = (struct ReliableMemory*)mmap(NULL, status.st_size, PROT_READ | PROT_WRITE, MAP_SHARED, pool->handle, 0)) == MAP_FAILED))
  {
    UnlockFile(pool->handle);
    pthread_rwlock_unlock(&pool->lock);
    free(share);
    return -ENOMEM;
  }

  ReleaseShare(pool, pool->share, RELIABLE_WEIGHT_STRONG);

  pool->share   = share;
  share->memory = memory;
  share->size   = status.st_size;

  // The second reference is for the monitor: another thread may replace the share before it is called
  atomic_store_explicit(&share->weight, 2 * RELIABLE_WEIGHT_STRONG, memory_order_relaxed);

  UnlockFile(pool->handle);
  pthread_rwlock_unlock(&pool->lock);

  CallReliableMonitor(RELIABLE_MONITOR_SHARE_CREATE, pool, share, NULL);
  ReleaseShare(pool, share, RELIABLE_WEIGHT_STRONG);

  return 1;
}

int CheckReliablePool(struct ReliablePool* pool)
{
  int result;

  pthread_rwlock_rdlock(&pool->lock);
  result = CheckMemoryTag(pool, pool->share->memory) * ESTALE;
  pthread_rwlock_unlock(&pool->lock);

  return result;
}

void* AllocateReliableBlock(struct ReliableDescriptor* descriptor, struct ReliablePool* pool, int type)
{
  struct ReliableBlock* block;
  struct ReliableShare* share;
  struct ReliableMemory* memory;

  for (block = NULL; block == NULL; )
  {
    pthread_rwlock_rdlock(&pool->lock);

    share  = pool->share;
    memory = share->memory;

    if (LockMemory(pool, memory) < 0)
    {
      // The pool belongs to another process now
      pthread_rwlock_unlock(&pool->lock);
      break;
    }

    if (PopFreeBlock(share, &block) < 0)
    {
      UnlockMemory(pool, memory);
      pthread_rwlock_unlock(&pool->lock);

      if (UpdateReliablePool(pool) < 0)
      {
        // Error updating the pool
        break;
      }

      continue;
    }

    if (block != NULL)
    {
      atomic_fetch_add_explicit(&share->weight, RELIABLE_WEIGHT_STRONG, memory_order_relaxed);
      atomic_fetch_add_explicit(&pool->count,   1,                      memory_order_relaxed);
      pthread_rwlock_unlock(&pool->lock);

      block->length = memory->size - offsetof(struct ReliableBlock, data);
      memset(block->data, 0, block->length);

      atomic_store_explicit(&block->count, 1, memory_order_release);

      // The type is published last: FreeReliableBlock sees a non-zero count once a non-free type is visible
      atomic_store_explicit(&block->type, (uint32_t)type, memory_order_release);

      // The monitor changes the block too, it has to be finished before a reset
      CallReliableMonitor(RELIABLE_MONITOR_BLOCK_ALLOCATE, pool, share, block);
      UnlockMemory(pool, memory);

      descriptor->pool  = pool;
      descriptor->share = share;
      descriptor->block = block;

      return block->data;
    }

    UnlockMemory(pool, memory);
    pthread_rwlock_unlock(&pool->lock);

    if (ExpandMemory(pool) < 0)
    {
      // Error expanding the pool
      break;
    }
  }

  descriptor->pool  = NULL;
  descriptor->share = NULL;
  descriptor->block = NULL;

  return NULL;
}

void* AttachReliableBlock(struct ReliableDescriptor* descriptor, struct ReliablePool* pool, uint32_t number, uint32_t tag, int any)
{
  struct ReliableBlock* block;
  struct ReliableShare* share;
  struct ReliableMemory* memory;

  descriptor->pool  = NULL;
  descriptor->share = NULL;
  descriptor->block = NULL;

  pthread_rwlock_rdlock(&pool->lock);

  if (CheckShareCapacity(pool->share, number) < 0)
  {
    pthread_rwlock_unlock(&pool->lock);
    UpdateReliablePool(pool);
    pthread_rwlock_rdlock(&pool->lock);
  }

  share  = pool->share;
  memory = share->memory;

  if (LockMemory(pool, memory) < 0)
  {
    pthread_rwlock_unlock(&pool->lock);
    return NULL;
  }

  if ((CheckShareCapacity(share, number) < 0) ||
      (number >= atomic_load_explicit(&memory->length, memory_order_acquire)))
  {
    UnlockMemory(pool, memory);
    pthread_rwlock_unlock(&pool->lock);
    return NULL;
  }

  block = (struct ReliableBlock*)(memory->data + (size_t)memory->size * (size_t)number);

  if (AcquireBlock(block, tag, any) < 0)
  {
    // The block is free or it is another one already
    UnlockMemory(pool, memory);
    pthread_rwlock_unlock(&pool->lock);
    return NULL;
  }

  atomic_fetch_add_explicit(&pool->count,   1,                      memory_order_relaxed);
  atomic_fetch_add_explicit(&share->weight, RELIABLE_WEIGHT_STRONG, memory_order_relaxed);

  descriptor->pool  = pool;
  descriptor->share = share;
  descriptor->block = block;

  UnlockMemory(pool, memory);
  pthread_rwlock_unlock(&pool->lock);

  CallReliableMonitor(RELIABLE_MONITOR_BLOCK_ATTACH, pool, share, block);

  return block->data;
}

void* ShareReliableBlock(const struct ReliableDescriptor* source, struct ReliableDescriptor* destination)
{
  struct ReliablePool* pool;
  struct ReliableShare* share;
  struct ReliableBlock* block;

  if ((source->pool != NULL) &&
      (LockMemory(source->pool, source->share->memory) == 0))
  {
    pool  = destination->pool  = source->pool;
    share = destination->share = source->share;
    block = destination->block = source->block;

    atomic_fetch_add_explicit(&pool->count,   1,                      memory_order_relaxed);
    atomic_fetch_add_explicit(&block->count,  1,                      memory_order_relaxed);
    atomic_fetch_add_explicit(&share->weight, RELIABLE_WEIGHT_STRONG, memory_order_relaxed);

    UnlockMemory(pool, share->memory);
    return block->data;
  }

  destination->pool  = NULL;
  destination->share = NULL;
  destination->block = NULL;
  return NULL;
}

void ReleaseReliableBlock(struct ReliableDescriptor* descriptor, int type)
{
  struct ReliablePool* pool;
  struct ReliableBlock* block;
  struct ReliableShare* share;

  if (descriptor->pool != NULL)
  {
    pool  = descriptor->pool;
    share = descriptor->share;
    block = descriptor->block;

    // A reset has dropped all references taken before it, the count belongs to new owners then
    if (LockMemory(pool, share->memory) == 0)
    {
      if (ReleaseBlock(block) > 0)
      {
        atomic_store_explicit(&block->type, (uint32_t)type, memory_order_release);
        CallReliableMonitor(RELIABLE_MONITOR_BLOCK_RELEASE, pool, share, block);

        if (type == RELIABLE_TYPE_FREE)
        {
          ClearBlock(block);
          PushFreeBlock(share->memory, block);
        }
        else
        {
          // The block is kept without references
          atomic_store_explicit(&block->count, 0, memory_order_release);
        }
      }

      UnlockMemory(pool, share->memory);
    }

    ReleaseShare(pool, share, RELIABLE_WEIGHT_STRONG);
    ReleasePool(pool);

    descriptor->pool  = NULL;
    descriptor->share = NULL;
    descriptor->block = NULL;
  }
}

void* RecoverReliableBlock(struct ReliableDescriptor* descriptor, struct ReliablePool* pool, struct ReliableBlock* block)
{
  struct ReliableShare* share;
  struct ReliableMemory* memory;
  int result;

  descriptor->pool  = NULL;
  descriptor->share = NULL;
  descriptor->block = NULL;

  pthread_rwlock_rdlock(&pool->lock);

  share  = pool->share;
  memory = share->memory;
  result = LockMemory(pool, memory);

  if (result == 0)
  {
    // The pool could grow since the block was found, its old mapping lives no longer than the caller of this function,
    // so the descriptor gets the same block in the current one

    result = CheckShareCapacity(share, block->number);
    block  = (struct ReliableBlock*)(memory->data + (size_t)memory->size * (size_t)block->number);

    if ((result == 0) &&
        ((result = AcquireIdleBlock(block)) == 0))
    {
      atomic_fetch_add_explicit(&pool->count,   1,                      memory_order_relaxed);
      atomic_fetch_add_explicit(&share->weight, RELIABLE_WEIGHT_STRONG, memory_order_relaxed);

      descriptor->pool  = pool;
      descriptor->share = share;
      descriptor->block = block;
    }

    UnlockMemory(pool, memory);
  }

  pthread_rwlock_unlock(&pool->lock);

  return (result == 0) ? block->data : NULL;
}

void RepairReliableBlock(struct ReliablePool* pool, struct ReliableBlock* block)
{
  // The damaged state is cleared, the inverted control differs from the checksum of content that matched it,
  // and the store marks the page dirty, so the next tracker flush publishes the block
  atomic_store_explicit(&block->hint, 0ULL, memory_order_relaxed);
  atomic_fetch_xor_explicit(&block->control, UINT32_MAX, memory_order_relaxed);
}

uint32_t ReserveReliableBlock(struct ReliablePool* pool, uuid_t identifier, int type)
{
  uint32_t number;
  struct ReliableBlock* block;
  struct ReliableShare* share;
  struct ReliableMemory* memory;

  for (block = NULL; block == NULL; )
  {
    pthread_rwlock_rdlock(&pool->lock);

    share  = pool->share;
    memory = share->memory;

    if (LockMemory(pool, memory) < 0)
    {
      // The pool belongs to another process now
      pthread_rwlock_unlock(&pool->lock);
      break;
    }

    if (PopFreeBlock(share, &block) < 0)
    {
      UnlockMemory(pool, memory);
      pthread_rwlock_unlock(&pool->lock);

      if (UpdateReliablePool(pool) < 0)
      {
        // Error updating the pool
        break;
      }

      continue;
    }

    if (block != NULL)
    {
      atomic_fetch_add_explicit(&share->weight, RELIABLE_WEIGHT_STRONG, memory_order_relaxed);
      pthread_rwlock_unlock(&pool->lock);

      block->length = memory->size - offsetof(struct ReliableBlock, data);

      atomic_store_explicit(&block->count,   0, memory_order_relaxed);
      atomic_store_explicit(&block->mark,    0, memory_order_relaxed);
      atomic_store_explicit(&block->control, 0, memory_order_relaxed);
      uuid_copy(block->identifier, identifier);
      memset(block->data, 0, block->length);

      // The type is published last: FreeReliableBlock sees a consistent block once a non-free type is visible
      atomic_store_explicit(&block->type, (uint32_t)type, memory_order_release);

      // The monitor changes the block too, it has to be finished before a reset
      CallReliableMonitor(RELIABLE_MONITOR_BLOCK_RESERVE, pool, share, block);
      UnlockMemory(pool, memory);

      // The block may be unmapped together with the share
      number = block->number;
      ReleaseShare(pool, share, RELIABLE_WEIGHT_STRONG);

      return number;
    }

    UnlockMemory(pool, memory);
    pthread_rwlock_unlock(&pool->lock);

    if (ExpandMemory(pool) < 0)
    {
      // Error expanding the pool
      break;
    }
  }

  return UINT32_MAX;
}

int FreeReliableBlock(struct ReliablePool* pool, uint32_t number, uuid_t identifier)
{
  int result;
  uint32_t type;
  uint64_t value;
  struct ReliableBlock* block;
  struct ReliableShare* share;
  struct ReliableMemory* memory;

  pthread_rwlock_rdlock(&pool->lock);

  if (CheckShareCapacity(pool->share, number) < 0)
  {
    pthread_rwlock_unlock(&pool->lock);
    UpdateReliablePool(pool);
    pthread_rwlock_rdlock(&pool->lock);
  }

  share  = pool->share;
  memory = share->memory;

  if (LockMemory(pool, memory) < 0)
  {
    pthread_rwlock_unlock(&pool->lock);
    return -ESTALE;
  }

  if ((CheckShareCapacity(share, number) < 0) ||
      (number >= atomic_load_explicit(&memory->length, memory_order_acquire)))
  {
    UnlockMemory(pool, memory);
    pthread_rwlock_unlock(&pool->lock);
    return -ENOENT;
  }

  block = (struct ReliableBlock*)(memory->data + (size_t)memory->size * (size_t)number);
  value = atomic_load_explicit(BLOCK_COUNT_WORD(block), memory_order_acquire);

  do
  {
    // The exchange succeeds only when the block is the same one that is checked here and has no references
    type   = atomic_load_explicit(&block->type, memory_order_acquire);
    result =
      ((type == RELIABLE_TYPE_FREE)     ||
       ((uuid_is_null(identifier) == 0) &&
        (uuid_compare(identifier, block->identifier) != 0)))     ? -ENOENT :
      ((uint32_t)(value >> BLOCK_COUNT_SHIFT)            != 0)   ? -EBUSY  :
                                                                   0;
  }
  while ((result == 0) &&
         (!atomic_compare_exchange_weak_explicit(BLOCK_COUNT_WORD(block), &value, value + BLOCK_COUNT_VALUE(COUNT_CLAIMED, 0), memory_order_acq_rel, memory_order_acquire)));

  if (result < 0)
  {
    UnlockMemory(pool, memory);
    pthread_rwlock_unlock(&pool->lock);
    return result;
  }

  atomic_fetch_add_explicit(&share->weight, RELIABLE_WEIGHT_STRONG, memory_order_relaxed);
  pthread_rwlock_unlock(&pool->lock);

  atomic_store_explicit(&block->type, RELIABLE_TYPE_FREE, memory_order_release);
  CallReliableMonitor(RELIABLE_MONITOR_BLOCK_FREE, pool, share, block);

  ClearBlock(block);
  PushFreeBlock(memory, block);
  UnlockMemory(pool, memory);
  ReleaseShare(pool, share, RELIABLE_WEIGHT_STRONG);

  return 0;
}

struct ReliableShare* MakeReliableShareCopy(struct ReliablePool* pool, struct ReliableShare* share)
{
  struct ReliableShare* result;
  struct ReliableMemory* memory;

  if (((result = (struct ReliableShare*)calloc(1, sizeof(struct ReliableShare))) == NULL) ||
      ((memory = (struct ReliableMemory*)mmap(NULL, share->size, PROT_READ | PROT_WRITE, MAP_SHARED, pool->handle, 0)) == MAP_FAILED))
  {
    free(result);
    return NULL;
  }

  result->size   = share->size;
  result->memory = memory;

  atomic_store_explicit(&result->weight, RELIABLE_WEIGHT_WEAK, memory_order_relaxed);

  return result;
}

void RetireReliableShare(struct ReliableShare* share)
{
  if (share != NULL)
  {
    // Call private implementation
    ReleaseShare(NULL, share, RELIABLE_WEIGHT_WEAK);
  }
}

void RetireReliablePool(struct ReliablePool* pool)
{
  if (pool != NULL)
  {
    // Call private implementation
    ReleasePool(pool);
  }
}

void CallReliableMonitor(int event, struct ReliablePool* pool, struct ReliableShare* share, struct ReliableBlock* block)
{
  struct ReliableMonitor* monitor;

  monitor = atomic_load_explicit(&pool->monitor, memory_order_relaxed);

  if (event == RELIABLE_MONITOR_POOL_RELEASE)
  {
    // RELIABLE_MONITOR_POOL_RELEASE should be a last message received by monitor
    monitor = atomic_exchange_explicit(&pool->monitor, NULL, memory_order_relaxed);
  }

  while (monitor != NULL)
  {
    monitor->function(event, pool, share, block, monitor->closure);
    monitor = monitor->next;
  }
}
