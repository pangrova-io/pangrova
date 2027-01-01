"""Async pull of a bounded synchronous reader on one owning thread."""
import asyncio
from concurrent.futures import ThreadPoolExecutor

_END = object()


async def pull_batches(open_reader):
    """One in-flight pull; context enter, next and exit on a single thread.

    Reader's original deadline bounds blocked I/O. Cancellation waits for the
    outstanding pull before closing its context; never cancel a future and
    pretend underlying stream has been released.
    """
    pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="pangrova-daft")
    context = None
    iterator = None
    loop = asyncio.get_running_loop()

    def advance():
        nonlocal context, iterator
        if context is None:
            candidate = open_reader()
            reader = candidate.__enter__()
            context = candidate
            iterator = iter(reader)
        return next(iterator, _END)

    def close():
        if context is not None:
            context.__exit__(None, None, None)

    pending = None
    try:
        while True:
            pending = loop.run_in_executor(pool, advance)
            item = await asyncio.shield(pending)
            pending = None
            if item is _END:
                return
            yield item
            del item
    finally:
        # Enqueue after any shielded in-flight pull, preserving thread affinity.
        closing = pool.submit(close)
        close_future = asyncio.wrap_future(closing)
        cancellation = None
        try:
            # Repeated task cancellation must not block the async event loop
            # while the sole owning thread is still inside next() or exit().
            # Wait for actual closure, then propagate the cancellation.
            while True:
                try:
                    await asyncio.shield(close_future)
                    break
                except asyncio.CancelledError as exc:
                    cancellation = exc
                    if close_future.done():
                        break
        finally:
            # Closure has completed. Join the executor; no owning thread
            # or stream is detached. Observe a failed pull even if close fails.
            pool.shutdown(wait=True)
            if pending is not None:
                # Consume a later exception from an orphaned, cancelled waiter.
                def observe(future):
                    if not future.cancelled():
                        future.exception()
                pending.add_done_callback(observe)
            closing.result()
        if cancellation is not None:
            raise cancellation
