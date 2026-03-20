# Producer-Consumer

A multithreaded data pipeline built from scratch in Python, focused on real-world concurrency and data processing fundamentals.

Producers read chunks of a CSV file and push them into a shared bounded buffer. Consumers pull from the buffer and collect rows for analytics. Everything runs concurrently with correct synchronization, no race conditions, no deadlocks.

---

## Architecture

```
CSV File
    ↓
[Producer 1] ──┐
[Producer 2] ──┼──→  [ BoundedBuffer ]  ──→  [Consumer 1] ──┐
[Producer 3] ──┘                              [Consumer 2] ──┴──→  CSVAnalytics → Report
```

- A Producer–Consumer pipeline using multithreading
- A bounded shared buffer with correct synchronization using wait()/notifyAll()
- Safe handling of full/empty buffer states while preventing race conditions
- A CSV analytics engine for filtering, grouping, and aggregation
- Unit tests and clear console reporting to validate correctness and edge cases

---

## Concepts Covered

### Concurrency

- **`threading.Condition`** — core synchronization primitive wrapping a lock with `wait()` and `notify_all()` support
- **Bounded Buffer** — fixed-capacity shared buffer built from scratch using `collections.deque`, without using Python's `queue.Queue`
- **Spurious wakeup guard** — `while` loop around every `wait()` call to re-check conditions on wakeup
- **Sentinel / Poison Pill pattern** — producers signal consumer shutdown by pushing `None` into the buffer; one sentinel per consumer
- **Daemon threads** — worker threads marked as daemon so they don't block process exit
- **Thread lifecycle** — correct start/join sequencing to guarantee all data is pushed before shutdown signals are sent
- **Silent failure prevention** — thread errors captured on the thread instance and checked by the main thread after `join()`

### Data Processing

- **Fluent interface / Builder pattern** — `CSVAnalytics` methods return new instances enabling chainable calls: `.filter().group_by()`
- **Strategy pattern** — `filter()` accepts a callable predicate, keeping the engine generic and reusable
- **Dispatch table** — `aggregate()` maps operation strings to lambdas instead of if/elif chains, making it easy to extend
- **Immutability** — `filter()` returns a new `CSVAnalytics` instance, never mutating the original rows
- **`defaultdict(list)`** — used in `group_by()` for clean key-existence-free grouping
- **Type casting** — all CSV values arrive as strings; the analytics engine explicitly casts to `float` at aggregation time

---

## How to Run

### Run the pipeline

```bash
python main.py
```

### Run all tests

```bash
python -m unittest discover tests -v
```

---

## Configuration

In `main.py`, adjust these parameters:

```python
run_pipeline(
     filepath="data/population.csv",
     num_producers=3,       # number of producer threads
     num_consumers=2,       # number of consumer threads
     buffer_capacity=10     # max items in the shared buffer at once
)
```

---

## Sample Output

```
[Producer-0] Done. Pushed 10 rows.
[Producer-1] Done. Pushed 10 rows.
[Producer-2] Done. Pushed 10 rows.
[Main] All producers finished.
[Main] Sentinel values sent.
[Consumer-0] Received sentinel. Stopping.
[Consumer-1] Received sentinel. Stopping.
[Consumer-0] Done. Collected 14 rows.
[Consumer-1] Done. Collected 16 rows.
[Main] All consumers finished.
[Main] Total rows collected: 30

---------------------------------------------
AVG of 'population' by group
---------------------------------------------
Argentina            3070000.00
Brazil              12330000.00
Canada               2930000.00
...
---------------------------------------------
```

---

## Dependencies

None. Standard library only — `threading`, `collections`, `csv`, `unittest`.

## Future Improvements

1. **Retry logic in Producer** — Currently, if `buffer.put()` fails, the row is silently lost. A real pipeline would retry failed puts N times before giving up and marking the row as dropped, with dropped_count reporting.

2. **Dynamic analytics via CLI** — Make filter threshold, group-by column, and aggregate operation configurable via argparse:

```bash
python main.py --group-by region --operation sum --filter-col population --filter-min 1000000
```
