import csv
from buffer.bounded_buffer import BoundedBuffer
from pipeline.producer import Producer
from pipeline.consumer import Consumer
from analytics.csv_analytics import CSVAnalytics

# Flow of the orchestrator
# CSV file -> load -> split -> producers -> buffer -> consumers -> analytics -> report

def load_csv(filepath: str) -> list[dict]:
    with open(filepath, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        return list(reader)
    
def split_data(data: list, n: int) -> list[list]:
    chunk_size = max(1, len(data)//n)
    return [data[i : i+chunk_size] for i in range(0, len(data), chunk_size)]

def run_pipeline(filepath, num_producers, num_consumers, buffer_capacity):
    rows = load_csv(filepath)
    buffer = BoundedBuffer(buffer_capacity)
    chunks = split_data(rows, num_producers)

    producers = [
        Producer(buffer, chunk, producer_id=i)
        for i, chunk in enumerate(chunks)
    ]

    consumers = [
        Consumer(buffer, consumer_id=i)
        for i in range(num_consumers)
    ]

    for p in producers: p.start()
    for c in consumers: c.start()

    for p in producers: p.join()
    for p in producers:
        if p.error:
            print(f"[Main] Producer-{p.producer_id} failed: {p.error}")
    print("[Main] All producers finished.")

    for _ in range(num_consumers):
        buffer.put(None)
    print("[Main] Sentinel values sent.")

    for c in consumers: c.join()
    for c in consumers:
        if c.error:
            print(f"[Main] Consumer-{c.consumer_id} failed: {c.error}")
    print("[Main] All consumers finished.")

    all_rows = []
    for c in consumers:
        all_rows.extend(c.results)
    print(f"[Main] Total rows collected: {len(all_rows)}")

    analytics = CSVAnalytics(all_rows)

    groups = (analytics
              .filter(lambda r: int(r["population"]) > 500_000)
              .group_by("country")
            )
    
    result = analytics.aggregate(groups, column="population", operation="avg")
    analytics.summary(result, operation="avg", column="population")

# --------------------------------------------

if __name__ == "__main__":
    run_pipeline(
        filepath="data/population.csv",
        num_producers=3,
        num_consumers=2,
        buffer_capacity=10
    )