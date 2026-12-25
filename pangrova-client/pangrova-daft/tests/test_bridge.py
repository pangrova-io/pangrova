import asyncio
from contextlib import aclosing, contextmanager
import importlib.util
import os
from pathlib import Path
import threading
import unittest

if os.environ.get("PANGROVA_INSTALLED_WHEEL_TEST") == "1":
    from pangrova_daft import _bridge as bridge
else:
    spec = importlib.util.spec_from_file_location("bridge", Path(__file__).parents[1] / "src/pangrova_daft/_bridge.py")
    bridge = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(bridge)


class AsyncBridgeTests(unittest.IsolatedAsyncioTestCase):
    async def test_thread_affinity_and_early_close(self):
        calls = []
        @contextmanager
        def reader():
            calls.append(("enter", threading.get_ident()))
            try:
                def values():
                    calls.append(("next", threading.get_ident()))
                    yield 1
                    raise AssertionError("must not prefetch")
                yield values()
            finally:
                calls.append(("close", threading.get_ident()))
        async with aclosing(bridge.pull_batches(reader)) as output:
            self.assertEqual(await anext(output), 1)
        self.assertEqual([x[0] for x in calls], ["enter", "next", "close"])
        self.assertEqual(len({x[1] for x in calls}), 1)
        self.assertNotEqual(calls[0][1], threading.get_ident())

    async def test_cancel_joins_inflight(self):
        entered, release, closed = threading.Event(), threading.Event(), threading.Event()
        @contextmanager
        def reader():
            try:
                def values():
                    entered.set()
                    if not release.wait(2):
                        raise RuntimeError("test timed out")
                    yield 1
                yield values()
            finally:
                closed.set()
        output = bridge.pull_batches(reader)
        task = asyncio.create_task(anext(output))
        self.assertTrue(await asyncio.to_thread(entered.wait, 2))
        task.cancel()
        await asyncio.sleep(0.02)
        self.assertFalse(task.done())
        release.set()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertTrue(closed.is_set())
        await output.aclose()

    async def test_exception_closes(self):
        closed = threading.Event()
        @contextmanager
        def reader():
            try:
                def values():
                    raise ValueError("reader error")
                    yield
                yield values()
            finally:
                closed.set()
        with self.assertRaisesRegex(ValueError, "reader error"):
            await anext(bridge.pull_batches(reader))
        self.assertTrue(closed.is_set())


    async def _loop_tick(self):
        tick = asyncio.Event()
        asyncio.get_running_loop().call_soon(tick.set)
        await tick.wait()

    async def _check_cancel_keeps_event_loop_live(self, output, task, entered, release, closed):
        watchdog_fired = threading.Event()

        def release_if_loop_blocks():
            watchdog_fired.set()
            release.set()

        # The independent watchdog lets a broken implementation finish instead
        # of hanging the suite: only this event loop should release I/O.
        watchdog = threading.Timer(5, release_if_loop_blocks)
        watchdog.daemon = True
        watchdog.start()
        try:
            self.assertTrue(await asyncio.to_thread(entered.wait, 2))
            for _ in range(3):
                task.cancel()
                # A distinct callback must make progress before the I/O can
                # finish, even after repeated cancellation of the consumer.
                await self._loop_tick()
                self.assertFalse(watchdog_fired.is_set(), "cancellation blocked the event loop")
                self.assertFalse(task.done(), "the owning thread must still be joined")
                self.assertFalse(closed.is_set())
        finally:
            release.set()
            watchdog.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
            await output.aclose()
        self.assertTrue(closed.is_set())

    async def test_repeated_cancellation_does_not_block_other_tasks(self):
        entered, release, closed = threading.Event(), threading.Event(), threading.Event()
        calls = []

        @contextmanager
        def reader():
            calls.append(("enter", threading.get_ident()))
            try:
                def values():
                    calls.append(("next", threading.get_ident()))
                    entered.set()
                    if not release.wait(8):
                        raise RuntimeError("test timed out")
                    yield 1
                yield values()
            finally:
                calls.append(("close", threading.get_ident()))
                closed.set()

        output = bridge.pull_batches(reader)
        task = asyncio.create_task(anext(output))
        await self._check_cancel_keeps_event_loop_live(output, task, entered, release, closed)
        self.assertEqual([call[0] for call in calls], ["enter", "next", "close"])
        self.assertEqual(len({call[1] for call in calls}), 1)

    async def test_cancelling_close_does_not_block_other_tasks(self):
        entered, release, closed = threading.Event(), threading.Event(), threading.Event()
        calls = []

        @contextmanager
        def reader():
            calls.append(("enter", threading.get_ident()))
            try:
                def values():
                    calls.append(("next", threading.get_ident()))
                    yield 1
                    raise AssertionError("must not prefetch")
                yield values()
            finally:
                calls.append(("close", threading.get_ident()))
                entered.set()
                if not release.wait(8):
                    raise RuntimeError("test timed out")
                closed.set()

        output = bridge.pull_batches(reader)
        self.assertEqual(await anext(output), 1)
        task = asyncio.create_task(output.aclose())
        await self._check_cancel_keeps_event_loop_live(output, task, entered, release, closed)
        self.assertEqual([call[0] for call in calls], ["enter", "next", "close"])
        self.assertEqual(len({call[1] for call in calls}), 1)

    async def test_close_error_is_not_hidden_by_cancellation(self):
        entered, release, closed = threading.Event(), threading.Event(), threading.Event()

        @contextmanager
        def reader():
            try:
                def values():
                    entered.set()
                    if not release.wait(2):
                        raise RuntimeError("test timed out")
                    raise ValueError("in-flight read error")
                    yield
                yield values()
            finally:
                closed.set()
                raise RuntimeError("reader close error")

        output = bridge.pull_batches(reader)
        task = asyncio.create_task(anext(output))
        self.assertTrue(await asyncio.to_thread(entered.wait, 2))
        task.cancel()
        await self._loop_tick()
        task.cancel()
        release.set()
        with self.assertRaisesRegex(RuntimeError, "reader close error"):
            await task
        self.assertTrue(closed.is_set())
        await output.aclose()
        # The failed in-flight pull remains observed even when close raises.
        await self._loop_tick()


if __name__ == "__main__":
    unittest.main()
