#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <malloc.h>
#include <string.h>
#include <unistd.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <sys/types.h>

#include "ReliablePool.h"

#define GRANULARITY  1024

_Static_assert((offsetof(struct ReliableBlock, next)   % sizeof(uint64_t))      == 0, "ReliableBlock.next must be 64-bit aligned");
_Static_assert((offsetof(struct ReliableBlock, mark)   % sizeof(uint64_t))      == 0, "ReliableBlock.mark must be 64-bit aligned");
_Static_assert((offsetof(struct ReliableBlock, data)   % __BIGGEST_ALIGNMENT__) == 0, "ReliableBlock.data must be aligned to __BIGGEST_ALIGNMENT__");
_Static_assert((offsetof(struct ReliableMemory, tag)   % sizeof(uint64_t))      == 0, "ReliableMemory.tag must be 64-bit aligned");
_Static_assert((offsetof(struct ReliableMemory, floor) % sizeof(uint64_t))      == 0, "ReliableMemory.floor must be 64-bit aligned");
_Static_assert((offsetof(struct ReliableMemory, free)  % sizeof(uint64_t))      == 0, "ReliableMemory.free must be 64-bit aligned");
_Static_assert((offsetof(struct ReliableMemory, data)  % __BIGGEST_ALIGNMENT__) == 0, "ReliableMemory.data must be aligned to __BIGGEST_ALIGNMENT__");

static inline int AcquireBlock(ATOMIC(uint32_t)* counter)
{
  uint32_t value;

  value = atomic_load_explicit(counter, memory_order_acquire);

  while (value != 0)
    if (atomic_compare_exchange_weak_explicit(counter, &value, value + 1, memory_order_acq_rel, memory_order_acquire))
      return 0;

  return -1;
}

static inline int CheckMemoryTag(struct ReliablePool* pool, struct ReliableMemory* memory)
{
  return -(atomic_load_explicit(&memory->tag, memory_order_acquire) != pool->tag);
}

static inline uint32_t ReleaseBlock(struct ReliablePool* pool, struct ReliableMemory* memory, struct ReliableBlock* block)
{
  uint32_t value;

  value = atomic_load_explicit(&block->count, memory_order_acquire);

  // A reset has dropped all references taken before it, the count belongs to new owners then.
  // The result is the count before the release, zero when there was nothing to release

  while ((value != 0) &&
         (CheckMemoryTag(pool, memory) == 0))
    if (atomic_compare_exchange_weak_explicit(&block->count, &value, value - 1, memory_order_acq_rel, memory_order_acquire))
      return value;

  return 0;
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

static inline int TruncateFile(int handle, off_t length)
{
  int result;

  do result = ftruncate(handle, length);
  while ((result < 0) && (errno == EINTR));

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

static struct ReliablePool* CreateNewMemory(int handle, const char* name, size_t size, size_t length, uint32_t flags, struct ReliableMonitor* monitor)
{
  uint64_t tag;
  uint32_t number;
  struct ReliablePool* pool;
  struct ReliableShare* share;
  struct ReliableBlock* block;
  struct ReliableMemory* memory;

  pool   = (struct ReliablePool*)calloc(1, sizeof(struct ReliablePool));
  share  = (struct ReliableShare*)calloc(1, sizeof(struct ReliableShare));

  if ((pool  == NULL) ||
      (share == NULL) ||
      (TruncateFile(handle, size) < 0) ||
      ((memory = mmap(NULL, size, PROT_READ | PROT_WRITE, MAP_SHARED, handle, 0)) == MAP_FAILED))
  {
    free(pool);
    free(share);
    return NULL;
  }

  // The file might hold a pool of another format, still opened by other processes
  tag = atomic_load_explicit(&memory->tag, memory_order_relaxed) + 1;

  memset(memory, 0, sizeof(struct ReliableMemory));
  atomic_store_explicit(&memory->tag, tag, memory_order_release);

  number        = (size - sizeof(struct ReliableMemory)) / length;
  memory->size  = length;

  atomic_store_explicit(&memory->length, number, memory_order_relaxed);
  atomic_store_explicit(&memory->free, (uint64_t)UINT32_MAX, memory_order_relaxed);
  strncpy(memory->name, name, RELIABLE_MEMORY_NAME_LENGTH);

  pool->share   = share;
  pool->handle  = handle;
  pool->grain   = size;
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

  CallReliableMonitor(RELIABLE_MONITOR_POOL_CREATE, pool, share, NULL);
  return pool;
}

static struct ReliablePool* UseExistingMemory(int handle, const char* name, size_t size, size_t length, size_t grain, uint32_t flags, struct ReliableMonitor* monitor, ReliableRecoveryFunction function, void* closure)
{
  uint32_t number;
  struct ReliablePool* pool;
  struct ReliableBlock* block;
  struct ReliableShare* share;
  struct ReliableMemory* memory;

  if ((size < sizeof(struct ReliableMemory)) ||
      ((memory = (struct ReliableMemory*)mmap(NULL, size, PROT_READ | PROT_WRITE, MAP_SHARED, handle, 0)) == MAP_FAILED))
  {
    // An error occurred
    return NULL;
  }

  if ((memory->size  != length) ||
      (memory->magic != RELIABLE_MEMORY_MAGIC) ||
      (strncmp(memory->name, name, RELIABLE_MEMORY_NAME_LENGTH) != 0))
  {
    // Wrong data format
    munmap(memory, size);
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
    // Has to be done before any change of blocks: references of other processes become invalid from now on
    atomic_fetch_add_explicit(&memory->tag, 1, memory_order_seq_cst);
  }

  pool->handle  = handle;
  pool->grain   = grain;
  pool->tag     = atomic_load_explicit(&memory->tag, memory_order_acquire);
  pool->share   = share;
  share->memory = memory;
  share->size   = size;

  pthread_rwlock_init(&pool->lock, NULL);

  atomic_store_explicit(&pool->monitor, monitor,                memory_order_relaxed);
  atomic_store_explicit(&pool->count,   1,                      memory_order_relaxed);
  atomic_store_explicit(&share->weight, RELIABLE_WEIGHT_STRONG, memory_order_relaxed);

  for (number = 0; number < atomic_load_explicit(&memory->length, memory_order_relaxed); ++ number)
  {
    block = (struct ReliableBlock*)(memory->data + (size_t)memory->size * (size_t)number);

    if ((block->type != RELIABLE_TYPE_FREE) &&
        (atomic_load_explicit(&block->mark, memory_order_relaxed) & 1ULL))
    {
      // A transfer interrupted by the crash left its lock, the copy is damaged
      atomic_fetch_or_explicit(&block->hint, 1ULL, memory_order_relaxed);
      atomic_store_explicit(&block->mark, 0ULL, memory_order_relaxed);
    }
  }

  CallReliableMonitor(RELIABLE_MONITOR_POOL_CREATE, pool, share, NULL);

  if (flags & RELIABLE_FLAG_RESET)
  {
    for (number = 0; number < atomic_load_explicit(&memory->length, memory_order_relaxed); ++ number)
    {
      block = (struct ReliableBlock*)(memory->data + (size_t)memory->size * (size_t)number);

      if (block->type != RELIABLE_TYPE_FREE)
      {
        atomic_store_explicit(&block->count, 0, memory_order_relaxed);

        if ((function != NULL) &&
            (block->type == RELIABLE_TYPE_RECOVERABLE) &&
            (block->type  = function(pool, block, closure)))
        {
          CallReliableMonitor(RELIABLE_MONITOR_BLOCK_RECOVER, pool, share, block);
          continue;
        }

        block->type = RELIABLE_TYPE_FREE;
        uuid_clear(block->identifier);
        atomic_store_explicit(&block->hint,    0, memory_order_relaxed);
        atomic_store_explicit(&block->mark,    0, memory_order_relaxed);
        atomic_store_explicit(&block->control, 0, memory_order_relaxed);
        PushFreeBlock(memory, block);
      }
    }
  }

  return pool;
}

static int ExpandMemory(struct ReliablePool* pool)
{
  size_t size;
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

  if (fstat(pool->handle, &status) < 0)
  {
    UnlockFile(pool->handle);
    pthread_rwlock_unlock(&pool->lock);
    return -1;
  }

  share  = pool->share;
  memory = share->memory;
  size   = status.st_size + pool->grain;
  length = (size - sizeof(struct ReliableMemory)) / memory->size;

  if (((share  = (struct ReliableShare*)calloc(1, sizeof(struct ReliableShare))) == NULL) ||
      (TruncateFile(pool->handle, size) < 0) ||
      ((memory = (struct ReliableMemory*)mmap(NULL, size, PROT_READ | PROT_WRITE, MAP_SHARED, pool->handle, 0)) == MAP_FAILED))
  {
    UnlockFile(pool->handle);
    pthread_rwlock_unlock(&pool->lock);
    free(share);
    return -1;
  }

  ReleaseShare(pool, pool->share, RELIABLE_WEIGHT_STRONG);

  share->memory = memory;
  share->size   = size;
  pool->share   = share;

  atomic_store_explicit(&share->weight, RELIABLE_WEIGHT_STRONG, memory_order_relaxed);

  // The new blocks are linked among themselves, published by the length and only then put on the
  // free list by one exchange. A crash before the length leaves them unreachable, and the next
  // expansion links them again; a crash after it leaves them out of the free list. Blocks put on
  // the list before the length would be pushed once more by the next expansion after a restart,
  // and one block would be given to two owners

  first = NULL;
  last  = NULL;

  for (number = length; number > atomic_load_explicit(&memory->length, memory_order_relaxed); )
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
      atomic_store_explicit(&block->next, ((uint64_t)atomic_fetch_add_explicit(&first->tag, 1, memory_order_relaxed) << 32) | first->number, memory_order_relaxed);
    }

    first = block;
  }

  atomic_store_explicit(&memory->length, length, memory_order_release);

  if (first != NULL)
  {
    PushFreeBlockRange(memory, first, last);
  }

  UnlockFile(pool->handle);
  pthread_rwlock_unlock(&pool->lock);

  CallReliableMonitor(RELIABLE_MONITOR_SHARE_CREATE, pool, share, NULL);

  return 0;
}

struct ReliablePool* CreateReliablePool(int handle, const char* name, size_t length, uint32_t flags, struct ReliableMonitor* monitor, ReliableRecoveryFunction function, void* closure)
{
  size_t grain;
  struct stat status;
  struct ReliablePool* pool;

  if (LockFileWrite(handle) == 0)
  {
    length += sizeof(struct ReliableBlock);
    length  = (length + __BIGGEST_ALIGNMENT__ - 1) & ~(__BIGGEST_ALIGNMENT__ - 1);
    grain   = length * GRANULARITY;
    grain   = (grain + getpagesize() - 1) & ~(getpagesize() - 1);

    if ((fstat(handle, &status) == 0) &&
        ((pool = UseExistingMemory(handle, name, status.st_size, length, grain, flags, monitor, function, closure)) ||
         (pool = CreateNewMemory(handle, name, grain, length, flags, monitor))))
    {
      if (fstat(handle, &status) == 0)
      {
        // The file might be created by CreateNewMemory
        pool->time = status.st_ctime;
      }

      UnlockFile(handle);
      return pool;
    }

    UnlockFile(handle);
  }

  return NULL;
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

  atomic_store_explicit(&share->weight, RELIABLE_WEIGHT_STRONG, memory_order_relaxed);

  UnlockFile(pool->handle);
  pthread_rwlock_unlock(&pool->lock);

  CallReliableMonitor(RELIABLE_MONITOR_SHARE_CREATE, pool, share, NULL);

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

    if (CheckMemoryTag(pool, memory) < 0)
    {
      // The pool belongs to another process now
      pthread_rwlock_unlock(&pool->lock);
      break;
    }

    if (PopFreeBlock(share, &block) < 0)
    {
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

      CallReliableMonitor(RELIABLE_MONITOR_BLOCK_ALLOCATE, pool, share, block);

      descriptor->pool  = pool;
      descriptor->share = share;
      descriptor->block = block;

      return block->data;
    }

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

  if ((CheckMemoryTag(pool, memory)      < 0) ||
      (CheckShareCapacity(share, number) < 0) ||
      (number >= atomic_load_explicit(&memory->length, memory_order_acquire)))
  {
    pthread_rwlock_unlock(&pool->lock);
    return NULL;
  }

  block = (struct ReliableBlock*)(memory->data + (size_t)memory->size * (size_t)number);

  if (((any == 0) &&
       (tag != atomic_load_explicit(&block->tag, memory_order_acquire))) ||
      (AcquireBlock(&block->count) < 0))
  {
    pthread_rwlock_unlock(&pool->lock);
    return NULL;
  }

  atomic_fetch_add_explicit(&pool->count,   1,                      memory_order_relaxed);
  atomic_fetch_add_explicit(&share->weight, RELIABLE_WEIGHT_STRONG, memory_order_relaxed);

  descriptor->pool  = pool;
  descriptor->share = share;
  descriptor->block = block;

  pthread_rwlock_unlock(&pool->lock);

  if ((CheckMemoryTag(pool, memory) < 0) ||
      ((any == 0) &&
       (tag != atomic_load_explicit(&block->tag, memory_order_acquire))))
  {
    // The pool was reset or the block was recycled between the check and the acquisition of the count
    ReleaseReliableBlock(descriptor, RELIABLE_TYPE_FREE);
    return NULL;
  }

  CallReliableMonitor(RELIABLE_MONITOR_BLOCK_ATTACH, pool, share, block);

  return block->data;
}

void* ShareReliableBlock(const struct ReliableDescriptor* source, struct ReliableDescriptor* destination)
{
  struct ReliablePool* pool;
  struct ReliableShare* share;
  struct ReliableBlock* block;

  if ((source->pool != NULL) &&
      (CheckMemoryTag(source->pool, source->share->memory) == 0))
  {
    pool  = destination->pool  = source->pool;
    share = destination->share = source->share;
    block = destination->block = source->block;

    atomic_fetch_add_explicit(&pool->count,   1,                      memory_order_relaxed);
    atomic_fetch_add_explicit(&block->count,  1,                      memory_order_relaxed);
    atomic_fetch_add_explicit(&share->weight, RELIABLE_WEIGHT_STRONG, memory_order_relaxed);
    return block->data;
  }

  destination->pool  = NULL;
  destination->share = NULL;
  destination->block = NULL;
  return NULL;
}

void ReleaseReliableBlock(struct ReliableDescriptor* descriptor, int type)
{
  uint32_t current;
  struct ReliablePool* pool;
  struct ReliableBlock* block;
  struct ReliableShare* share;

  if (descriptor->pool != NULL)
  {
    pool  = descriptor->pool;
    share = descriptor->share;
    block = descriptor->block;

    // The type is stable while the count is held
    current = atomic_load_explicit(&block->type, memory_order_acquire);

    if (ReleaseBlock(pool, share->memory, block) == 1)
    {
      if (atomic_compare_exchange_strong_explicit(&block->type, &current, (uint32_t)type, memory_order_acq_rel, memory_order_relaxed))
      {
        CallReliableMonitor(RELIABLE_MONITOR_BLOCK_RELEASE, pool, share, block);

        if (type == RELIABLE_TYPE_FREE)
        {
          uuid_clear(block->identifier);
          atomic_store_explicit(&block->hint,    0, memory_order_relaxed);
          atomic_store_explicit(&block->mark,    0, memory_order_relaxed);
          atomic_store_explicit(&block->control, 0, memory_order_relaxed);
          PushFreeBlock(share->memory, block);
        }
      }

      // On the failure a concurrent FreeReliableBlock has already freed the block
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

  share = pool->share;

  descriptor->pool  = pool;
  descriptor->share = share;
  descriptor->block = block;

  atomic_fetch_add_explicit(&pool->count,   1,                      memory_order_relaxed);
  atomic_fetch_add_explicit(&block->count,  1,                      memory_order_relaxed);
  atomic_fetch_add_explicit(&share->weight, RELIABLE_WEIGHT_STRONG, memory_order_relaxed);

  return block->data;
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
  struct ReliableBlock* block;
  struct ReliableShare* share;
  struct ReliableMemory* memory;

  for (block = NULL; block == NULL; )
  {
    pthread_rwlock_rdlock(&pool->lock);

    share  = pool->share;
    memory = share->memory;

    if (CheckMemoryTag(pool, memory) < 0)
    {
      // The pool belongs to another process now
      pthread_rwlock_unlock(&pool->lock);
      break;
    }

    if (PopFreeBlock(share, &block) < 0)
    {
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

      CallReliableMonitor(RELIABLE_MONITOR_BLOCK_RESERVE, pool, share, block);

      ReleaseShare(pool, share, RELIABLE_WEIGHT_STRONG);

      return block->number;
    }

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
  uint32_t type;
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

  if (CheckMemoryTag(pool, memory) < 0)
  {
    pthread_rwlock_unlock(&pool->lock);
    return -ESTALE;
  }

  if ((CheckShareCapacity(share, number) < 0) ||
      (number >= atomic_load_explicit(&memory->length, memory_order_acquire)))
  {
    pthread_rwlock_unlock(&pool->lock);
    return -ENOENT;
  }

  block = (struct ReliableBlock*)(memory->data + (size_t)memory->size * (size_t)number);
  type  = atomic_load_explicit(&block->type, memory_order_acquire);

  if ((type == RELIABLE_TYPE_FREE)     ||
      ((uuid_is_null(identifier) == 0) &&
       (uuid_compare(identifier, block->identifier) != 0)))
  {
    pthread_rwlock_unlock(&pool->lock);
    return -ENOENT;
  }

  if (atomic_load_explicit(&block->count, memory_order_acquire) != 0)
  {
    pthread_rwlock_unlock(&pool->lock);
    return -EBUSY;
  }

  if (!atomic_compare_exchange_strong_explicit(&block->type, &type, RELIABLE_TYPE_FREE, memory_order_acq_rel, memory_order_relaxed))
  {
    // A concurrent FreeReliableBlock or ReleaseReliableBlock has already taken over the block
    pthread_rwlock_unlock(&pool->lock);
    return -ENOENT;
  }

  if (atomic_load_explicit(&block->count, memory_order_acquire) != 0)
  {
    // The block was freed and allocated again in between,
    // the successful exchange means the type still holds the same value, so the store reverts the claim
    atomic_store_explicit(&block->type, type, memory_order_release);
    pthread_rwlock_unlock(&pool->lock);
    return -EBUSY;
  }

  atomic_fetch_add_explicit(&share->weight, RELIABLE_WEIGHT_STRONG, memory_order_relaxed);
  pthread_rwlock_unlock(&pool->lock);

  CallReliableMonitor(RELIABLE_MONITOR_BLOCK_FREE, pool, share, block);

  uuid_clear(block->identifier);
  atomic_store_explicit(&block->hint,    0, memory_order_relaxed);
  atomic_store_explicit(&block->mark,    0, memory_order_relaxed);
  atomic_store_explicit(&block->control, 0, memory_order_relaxed);

  PushFreeBlock(memory, block);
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
