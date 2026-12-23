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


if __name__ == "__main__":
    unittest.main()
