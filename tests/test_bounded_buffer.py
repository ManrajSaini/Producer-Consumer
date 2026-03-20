import unittest
import time
from threading import Thread
from threading import Lock
from buffer.bounded_buffer import BoundedBuffer

class TestBoundedBuffer(unittest.TestCase):
    def test_basic_put_get(self):
        buf = BoundedBuffer(3)
        buf.put("a")
        buf.put("b")
        self.assertEqual(buf.size(), 2)
        self.assertEqual(buf.get(), "a")
        self.assertEqual(buf.get(), "b")

    def test_starts_empty(self):
        buf = BoundedBuffer(5)
        self.assertTrue(buf.is_empty())
        self.assertEqual(buf.size(), 0)

    def test_get_blocks_on_empty(self):
        buf = BoundedBuffer(3)
        results = []

        def delayed_put():
            time.sleep(0.1)
            buf.put("item")

        t = Thread(target=delayed_put)
        t.start()
        results.append(buf.get())
        t.join()

        self.assertEqual(results[0], "item")

    def test_put_blocks_on_full(self):
        buf = BoundedBuffer(2)
        buf.put("a")
        buf.put("b")

        put_completed = []

        def delayed_put():
            buf.put("c")
            put_completed.append(True)

        t = Thread(target=delayed_put, daemon=True)
        t.start()
        time.sleep(0.1)

        self.assertEqual(len(put_completed), 0)
        buf.get()
        t.join()
        self.assertEqual(len(put_completed), 1)

    def test_concurrent_access(self):
        buf = BoundedBuffer(5)
        num_items = 100
        results = []
        lock = Lock()

        def producer():
            for i in range(num_items):
                buf.put(i)

        def consumer():
            for _ in range(num_items):
                item = buf.get()
                with lock:
                    results.append(item)

        t1 = Thread(target=producer)
        t2 = Thread(target=consumer)
        t1.start()
        t2.start()
        t1.join()
        t2.join()

        self.assertEqual(len(results), num_items)
        self.assertEqual(sorted(results), list(range(num_items)))