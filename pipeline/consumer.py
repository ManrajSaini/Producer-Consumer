from threading import Thread

class Consumer(Thread):
    def __init__(self, buffer, consumer_id: int):
        super().__init__(daemon=True)
        self.buffer = buffer
        self.consumer_id = consumer_id
        self.results = []   # collecting rows for analytics
        self.error = None

    def run(self):
        try:
            while True: # keep running until we see poison pill (None)
                item = self.buffer.get()
                if item is None:
                    print(f"[Consumer-{self.consumer_id}] Received sentinel. Stopping")
                    break
                self.results.append(item)
            print(f"[Consumer-{self.consumer_id}] Done. Collected {len(self.results)} rows")
        except Exception as e:
            self.error = e
            print(f"[Consumer-{self.consumer_id}] ERROR: {e}")