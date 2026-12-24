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
        try:
            await asyncio.shield(asyncio.wrap_future(closing))
        finally:
            # Even a second cancellation must not leave an owning thread/stream.
            pool.shutdown(wait=True)
            closing.result()
            if pending is not None:
                # Consume a later exception from an orphaned, cancelled waiter.
                def observe(future):
                    if not future.cancelled():
                        future.exception()
                pending.add_done_callback(observe)
