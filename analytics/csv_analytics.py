from collections import defaultdict

class CSVAnalytics:
    def __init__(self, rows: list[dict]):
        self.rows = rows

    def filter(self, predicate) -> "CSVAnalytics":
        filtered = [row for row in self.rows if predicate(row)]
        return CSVAnalytics(filtered)
    
    def group_by(self, key: str) -> dict[str, list]:
        groups = defaultdict(list)
        for row in self.rows:
            groups[row[key]].append(row)
        return dict(groups)
    
    def aggregate(self, groups: dict, column: str, operation: str) -> dict:
        ops = {
            "count": lambda vals: len(vals),
            "sum": lambda vals: sum(vals),
            "avg": lambda vals: sum(vals)/len(vals) if vals else 0,
            "min": lambda vals: min(vals),
            "max": lambda vals: max(vals),
        }

        if operation not in ops:
            raise ValueError(f"Unsupported operation: '{operation}'. Choose from {list(ops.keys())}")
        
        result = {}
        for group_key, rows in groups.items():
            vals = [float(row[column]) for row in rows]
            result[group_key] = ops[operation](vals)

        return result
    
    def summary(self, result: dict, operation: str, column: str):
        if not result:
            print(f"(no data)")
        
        print(f"\n{'-'*45}")
        print(f"{operation.upper()} of '{column}' by group")
        print(f"{'-'*45}")

        for group, value in sorted(result.items()):
            print(f"{group:<20} {value:>10.2f}")
        print(f"{'-'*45}\n")