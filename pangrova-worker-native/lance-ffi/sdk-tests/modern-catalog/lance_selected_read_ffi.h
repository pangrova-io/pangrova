/*
 * Private exact selected partition ABI for independent Native qualification.
 * This is NOT an alternative network task admission or ordinary reader route.
 * This candidate header is available only in the SDK qualification suite;
 * the default production archive deliberately exports NONE of these symbols.
 */
#ifndef LANCE_SELECTED_READ_FFI_H
#define LANCE_SELECTED_READ_FFI_H

#include "lance_c_ffi.h"

#ifdef __cplusplus
extern "C" {
#endif

#define PANGROVA_LANCE_SELECTED_READ_ABI_VERSION 1u

typedef struct LanceCSelectedReadTask LanceCSelectedReadTask;
typedef struct LanceCSelectedPartition LanceCSelectedPartition;

uint32_t lance_ffi_selected_read_abi_version(void);

/* The authenticated host supplies the original task deadline and already
 * admitted partition row/metadata/decode bounds. The host still owns every
 * provider byte/call grant, credential lease, and actual task cancellation. */
LanceCSelectedReadTask* lance_ffi_selected_read_task_open(uint64_t deadline_epoch_ms,
    uint64_t row_bound, uint64_t metadata_bytes, uint64_t decoded_bytes);

/* The caller serializes task open/close with cursor operations; distinct
 * active cursors share the same joined SDK callback latch.
 * Seals and joins this task's SDK callback latch; consumes the task handle.
 * Successful join is not an authorization/lease-retirement receipt. Host
 * cancellation/retirement still owns its actual transport resources. */
int32_t lance_ffi_selected_read_task_close(LanceCSelectedReadTask* task);

/* The canonical ScanPartitionDetail is the original accepted split with
 * exact selected receipts and physical projection fixed by the actual plan.
 * Host must already authenticate the catalog/root/tenant and exact receipt
 * union. Order is manifest, then original selected objects in wire order.
 * Slots are mutable and each consumed slot is cleared exactly once. On
 * failure the host releases ONLY still-owned nonempty slots; Rust drains its
 * entered joined calls through the original task owner, never a second lease.
 * No callback receives a provider path or request to discover an object.
 * All pointers and slots are borrowed only during this synchronous call.
 */
LanceCSelectedPartition* lance_ffi_selected_partition_open(LanceCSelectedReadTask* task,
    const uint8_t* canonical_partition, size_t partition_len,
    LanceCJoinedReadOwner* owners, size_t owner_count);

/* Export the originally accepted base schema. Each nonempty next batch
 * contains exactly the frozen physical projection in its original order. */
int32_t lance_ffi_selected_partition_schema(const LanceCSelectedPartition* reader,
    struct ArrowSchema* out_schema);

/* One cursor is single-threaded. 1=batch, 0=exhausted, -1=error.
 * Successful output owns Arrow buffers independently of cursor lifetime. */
int32_t lance_ffi_selected_partition_next(LanceCSelectedPartition* reader,
    uint64_t max_rows, struct ArrowArray* out_array, struct ArrowSchema* out_schema);

/* Release this cursor only, not the governing task or another cursor. */
void lance_ffi_selected_partition_close(LanceCSelectedPartition* reader);

#ifdef __cplusplus
}
#endif
#endif
