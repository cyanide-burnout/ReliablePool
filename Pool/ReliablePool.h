#ifndef RELIABLEPOOL_H
#define RELIABLEPOOL_H

#include <stddef.h>
#include <stdint.h>
#include <time.h>
#include <uuid.h>

#ifndef __cplusplus
#include <pthread.h>
#include <stdatomic.h>
#define ATOMIC(type)  type _Atomic
#else
#include <new>
#include <memory>
#include <atomic>
#include <typeinfo>
#include <stdexcept>
#include <type_traits>
#define ATOMIC(type)  std::atomic<type>
#endif

#ifdef __cplusplus
extern "C"
{
#endif

#define RELIABLE_MEMORY_MAGIC        7
#define RELIABLE_MEMORY_NAME_LENGTH  8

#define RELIABLE_TYPE_FREE             0
#define RELIABLE_TYPE_RECOVERABLE      1
#define RELIABLE_TYPE_NON_RECOVERABLE  2

#define RELIABLE_FLAG_RESET  (1UL << 0)

// Every operation that changes counts of blocks or the free list adds RELIABLE_LOCK_USER for its time.
// A reset takes RELIABLE_LOCK_RESET to refuse new users and to wait for the ones inside, then changes
// the tag and holds RELIABLE_LOCK_BUILD until all blocks are recovered or freed

#define RELIABLE_LOCK_RESET  1
#define RELIABLE_LOCK_BUILD  2
#define RELIABLE_LOCK_USER   4

#define RELIABLE_MONITOR_POOL_CREATE     0
#define RELIABLE_MONITOR_POOL_RELEASE    1
#define RELIABLE_MONITOR_SHARE_CREATE    2
#define RELIABLE_MONITOR_SHARE_DESTROY   3
#define RELIABLE_MONITOR_BLOCK_ALLOCATE  4
#define RELIABLE_MONITOR_BLOCK_RECOVER   5
#define RELIABLE_MONITOR_BLOCK_ATTACH    6
#define RELIABLE_MONITOR_BLOCK_RELEASE   7
#define RELIABLE_MONITOR_BLOCK_RESERVE   8
#define RELIABLE_MONITOR_BLOCK_FREE      9

#define RELIABLE_MONITOR_CLOSURE_COUNT  4

#define RELIABLE_WEIGHT_WEAK    (1UL << 0)
#define RELIABLE_WEIGHT_STRONG  (1UL << 32)

struct ReliablePool;
struct ReliableShare;
struct ReliableBlock;

typedef int (*ReliableRecoveryFunction)(struct ReliablePool* pool, struct ReliableBlock* block, void* closure);
typedef void (*ReliableMonitorFunction)(int event, struct ReliablePool* pool, struct ReliableShare* share, struct ReliableBlock* block, void* closure);

struct ReliableBlock
{
  ATOMIC(uint32_t) type;      // ┌ RELIABLE_TYPE_*                        ┐
  uint32_t number;            // │ Block number                           │
  ATOMIC(uint64_t) next;      // │ Next free block                        ├─ [local only]
  ATOMIC(uint32_t) tag;       // │ Local version tag                      │
  ATOMIC(uint32_t) count;     // └ Count of references                    ┘
  ATOMIC(uint64_t) mark;      // ┌ Remote replication mark/fence          ┐
  ATOMIC(uint64_t) hint;      //   Replication hint                       │
  uuid_t identifier;          // └ Global block identifier                ├─ [replicable]
  ATOMIC(uint32_t) control;   //   CRC32C of data if block under tracking │
  uint32_t length;            //   Data length, can be filled by user     │
  uint8_t data[0];            //                                          ┘
};

struct ReliableMemory  // Structure behind the mmap
{
  uint32_t magic;                          // RELIABLE_MEMORY_MAGIC
  uint32_t flags;                          // Optional pool flags
  uint32_t size;                           // Block size including sizeof(struct ReliableBlock)
  ATOMIC(uint32_t) length;                 // Length of pool in blocks
  ATOMIC(uint64_t) free;                   // First free block
  ATOMIC(uint64_t) floor;                  // Floor of tokens reserved by monitors
  ATOMIC(uint32_t) lock;                   // ┌ RELIABLE_LOCK_*, futex word, changes together with the tag
  ATOMIC(uint32_t) tag;                    // └ Generation of pool, a reset changes it and voids references of other processes
  uint64_t reserved[2];                    //
  char name[RELIABLE_MEMORY_NAME_LENGTH];  //
  uint8_t data[0];
};

struct ReliableShare
{
  struct ReliableMemory* memory;                   // mmap-ed address
  size_t size;                                     // mmap-ed memory size
  ATOMIC(uint64_t) weight;                         // Weight of references
  void* closures[RELIABLE_MONITOR_CLOSURE_COUNT];  // Reserved for monitor/replicator
};

struct ReliableMonitor
{
  struct ReliableMonitor* next;
  ReliableMonitorFunction function;
  void* closure;
  const char* name;
};

struct ReliablePool
{
  int handle;                                      // Handle of file or memfd
  time_t time;                                     // Object creation time
  size_t grain;                                    // Growth of expansion
  uint32_t tag;                                    // Generation of memory at the opening
  struct ReliableShare* share;                     // Active memory share
  pthread_rwlock_t lock;                           // Lock for expand operation
  ATOMIC(uint32_t) count;                          // Count of references
  ATOMIC(struct ReliableMonitor*) monitor;         // First monitor
  void* closures[RELIABLE_MONITOR_CLOSURE_COUNT];  // Reserved for monitor/replicator
};

struct ReliableDescriptor
{
  struct ReliablePool* pool;
  struct ReliableShare* share;
  struct ReliableBlock* block;
};

struct ReliablePool* CreateReliablePool(int handle, const char* name, size_t length, uint32_t flags, struct ReliableMonitor* monitor, ReliableRecoveryFunction function, void* closure);
void ReleaseReliablePool(struct ReliablePool* pool);
int UpdateReliablePool(struct ReliablePool* pool);

// Returns -ESTALE when another process has reset the pool since it was opened here:
// blocks held are not ours any more, the pool has to be released and opened again
int CheckReliablePool(struct ReliablePool* pool);

void* AllocateReliableBlock(struct ReliableDescriptor* descriptor, struct ReliablePool* pool, int type);
void* AttachReliableBlock(struct ReliableDescriptor* descriptor, struct ReliablePool* pool, uint32_t number, uint32_t tag, int any);
void* ShareReliableBlock(const struct ReliableDescriptor* source, struct ReliableDescriptor* destination);
void ReleaseReliableBlock(struct ReliableDescriptor* descriptor, int type);

// Should be used inside the call of ReliableRecoveryFunction or to take over a replica, which has no references.
// Returns NULL when the block is free already or the pool is stale. The result may differ from the data of the block passed,
// when the pool has grown since then
void* RecoverReliableBlock(struct ReliableDescriptor* descriptor, struct ReliablePool* pool, struct ReliableBlock* block);

// Should be used by the application after rewriting a block reported by RELIABLE_MONITOR_BLOCK_DAMAGE
void RepairReliableBlock(struct ReliablePool* pool, struct ReliableBlock* block);

// Following functions should be use internally

void CallReliableMonitor(int event, struct ReliablePool* pool, struct ReliableShare* share, struct ReliableBlock* block);

uint32_t ReserveReliableBlock(struct ReliablePool* pool, uuid_t identifier, int type);
int FreeReliableBlock(struct ReliablePool* pool, uint32_t number, uuid_t identifier);

struct ReliableShare* MakeReliableShareCopy(struct ReliablePool* pool, struct ReliableShare* share);
void RetireReliableShare(struct ReliableShare* share);
void RetireReliablePool(struct ReliablePool* pool);

// C++ helpers

#ifdef __cplusplus
}

template<typename Type> class ReliableHolder
{
  public:

    static_assert(std::is_trivially_copyable<Type>::value && std::is_trivially_destructible<Type>::value,
      "ReliableHolder requires a trivially copyable and trivially destructible type");

    ReliableHolder()                                                                    noexcept  { descriptor = { };                                         }
    ReliableHolder(ReliableHolder&& other)                                              noexcept  { descriptor = other.descriptor, other.descriptor = { };    }
    ReliableHolder(const ReliableHolder& other)                                         noexcept  { ShareReliableBlock(&other.descriptor, &descriptor);       }
    ReliableHolder(struct ReliableDescriptor& other)                                    noexcept  { ShareReliableBlock(&other, &descriptor);                  }
    ReliableHolder(struct ReliablePool* pool, int type)                                 noexcept  { AllocateReliableBlock(&descriptor, pool, type);           }
    ReliableHolder(struct ReliablePool* pool, struct ReliableBlock* block)              noexcept  { RecoverReliableBlock(&descriptor, pool, block);           }
    ReliableHolder(struct ReliablePool* pool, uint32_t number, uint32_t tag, bool any)  noexcept  { AttachReliableBlock(&descriptor, pool, number, tag, any); }
    ~ReliableHolder()                                                                             { ReleaseReliableBlock(&descriptor, RELIABLE_TYPE_FREE);    }

    void release(int type)  { ReleaseReliableBlock(&descriptor, type);                }
    Type* get()             { return reinterpret_cast<Type*>(descriptor.block->data); }

    operator bool()         { return descriptor.pool && descriptor.block;             }
    Type* operator->()      { return reinterpret_cast<Type*>(descriptor.block->data); }

    ReliableHolder& operator=(const ReliableHolder& other)
    {
      if (this != &other)
      {
        ReleaseReliableBlock(&descriptor, RELIABLE_TYPE_FREE);
        ShareReliableBlock(&other.descriptor, &descriptor);
      }
      return *this;
    }

    ReliableHolder& operator=(ReliableHolder&& other)
    {
      if (this != &other)
      {
        ReleaseReliableBlock(&descriptor, RELIABLE_TYPE_FREE);
        descriptor       = other.descriptor;
        other.descriptor = { };
      }
      return *this;
    }

  private:

    struct ReliableDescriptor descriptor;

};

template<typename Type> class ReliableAllocator
{
  public:

    typedef Type value_type;
    typedef std::size_t size_type;
    typedef std::ptrdiff_t difference_type;

    template <typename Other> struct rebind
    {
      typedef std::allocator<Other> other;
    };

    struct Container
    {
      struct ReliableDescriptor descriptor;
      std::size_t type;
      Type data;
    };

    ReliableAllocator() noexcept
    {
      initial = RELIABLE_TYPE_RECOVERABLE;
      final   = RELIABLE_TYPE_FREE;
      pool    = nullptr;
      block   = nullptr;
    }

    ReliableAllocator(ReliableAllocator& other) noexcept
    {
      initial = other.initial;
      final   = other.final;
      pool    = other.pool;
      block   = nullptr;
    }

    ReliableAllocator(struct ReliablePool* pool, int initial = RELIABLE_TYPE_RECOVERABLE, int final = RELIABLE_TYPE_FREE) noexcept
    {
      this->initial = initial;
      this->final   = final;
      this->pool    = pool;
      this->block   = nullptr;
    }

    void assign(struct ReliablePool* pool, int initial = RELIABLE_TYPE_RECOVERABLE, int final = RELIABLE_TYPE_FREE) noexcept
    {
      this->initial = initial;
      this->final   = final;
      this->pool    = pool;
      this->block   = nullptr;
    }

    void assign(struct ReliablePool* pool, struct ReliableBlock* block) noexcept
    {
      this->pool  = pool;
      this->block = block;
    }

    struct ReliablePool* source() const noexcept
    {
      return pool;
    }

    [[nodiscard]] constexpr Type* allocate(std::size_t count)
    {
      Container* container;
      struct ReliableDescriptor descriptor;

      if ((count == 1) &&
          (pool != nullptr) &&
          (pool->share->memory->size >= size))
      {
        if ((block != nullptr) &&
            (container = reinterpret_cast<Container*>(block->data)))
        {
          if ((block->length   != sizeof(Container)) ||
              (container->type != typeid(Type).hash_code()))
          {
            block = nullptr;
            throw std::bad_alloc();
          }

          container = reinterpret_cast<Container*>(RecoverReliableBlock(&descriptor, pool, block));
          block     = nullptr;

          if (container == nullptr)
          {
            // The block is free already or the pool is stale
            throw std::bad_alloc();
          }

          container->type       = typeid(Type).hash_code();
          container->descriptor = descriptor;
          return &container->data;
        }

        if ((container = reinterpret_cast<Container*>(AllocateReliableBlock(&descriptor, pool, initial))))
        {
          descriptor.block->length = sizeof(Container);
          container->type          = typeid(Type).hash_code();
          container->descriptor    = descriptor;
          return &container->data;
        }
      }

      throw std::bad_alloc();
    }

    void deallocate(Type* pointer, std::size_t count) noexcept
    {
      Container* container;
      struct ReliableDescriptor descriptor;

      container  = reinterpret_cast<Container*>(reinterpret_cast<char*>(pointer) - offsetof(Container, data));
      descriptor = container->descriptor;

      // The descriptor is kept in the block, after a reset it may belong to another process.
      // The copy is valid only when the pool is not stale after it. In a stale pool there is no way to know
      // the share of the block, so the mapping stays until the process exits

      std::atomic_thread_fence(std::memory_order_acquire);

      if (CheckReliablePool(pool) == 0)
      {
        // The pool still belongs to this process
        ReleaseReliableBlock(&descriptor, final);
      }
    }

    static constexpr std::size_t length = sizeof(Container);
    static constexpr std::size_t size   = sizeof(struct ReliableBlock) + sizeof(Container);

  private:

    int final;
    int initial;
    struct ReliablePool* pool;
    struct ReliableBlock* block;

};

template <typename Type1, typename Type2> bool operator==(const ReliableAllocator<Type1>& allocator1, const ReliableAllocator<Type2>& allocator2) noexcept
{
  return std::is_same<Type1, Type2>::value && (allocator1.source() == allocator2.source());
};

#endif

#endif
