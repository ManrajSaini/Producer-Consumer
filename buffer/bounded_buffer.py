from threading import Condition
from collections import deque

class BoundedBuffer:
    def __init__(self, capacity: int):
        self.capacity = capacity
        self.buffer = deque()   # data structure
        self.condition = Condition()    #for synchronization, (lock, wait, notify)

    def put(self, item):
        with self.condition:
            # spurious wakeup guard
            while len(self.buffer) == self.capacity:
                self.condition.wait()
            self.buffer.append(item)
            self.condition.notify_all()

    def get(self):
        with self.condition:
            while len(self.buffer) == 0:
                self.condition.wait()
            item = self.buffer.popleft()
            self.condition.notify_all()
            return item
        
    def size(self):
        with self.condition:
            return len(self.buffer)
        
    def is_empty(self):
        with self.condition:
            return len(self.buffer) == 0

    # for debugging, print buffer state    
    def __repr__(self):
        with self.condition:
            return f"BoundedBuffer(size={len(self.buffer)}/{self.capacity})"