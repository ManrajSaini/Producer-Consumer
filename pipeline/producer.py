from threading import Thread

class Producer(Thread):
    def __init__(self, buffer, data: list, producer_id: int):
        super().__init__(daemon=True)
        self.buffer = buffer
        self.data = data
        self.producer_id = producer_id
        self.error = None

    def run(self):
        try:
            for row in self.data:
                self.buffer.put(row)
            print(f"[Producer-{self.producer_id}] Done. Pushed {len(self.data)} rows")
        except Exception as e:
            self.error = e
            print(f"[Producer-{self.producer_id}] ERROR: {e}")