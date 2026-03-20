import unittest
from buffer.bounded_buffer import BoundedBuffer
from pipeline.producer import Producer
from pipeline.consumer import Consumer

class TestPipeline(unittest.TestCase):
    def test_full_pipeline(self):
        rows = [
            {"city": f"city{i}", "country": "X", "population": str(i*1000)}
            for i in range(1, 21)
        ]

        buffer = BoundedBuffer(5)
        chunks = [rows[:10], rows[10:]]

        producers = [Producer(buffer, chunk, i) for i, chunk in enumerate(chunks)]
        consumers = [Consumer(buffer, i) for i in range(2)]

        for p in producers: p.start()
        for c in consumers: c.start()
        
        for p in producers: p.join()

        for _ in range(2): buffer.put(None)
        for c in consumers: c.join()

        all_rows = []
        for c in consumers: 
            all_rows.extend(c.results)

        self.assertEqual(len(all_rows), 20)