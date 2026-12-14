"""Generates a synthetic retail sales CSV (seeded, so it is reproducible).

python scripts/make_dataset.py 5000 data/sales-5000.csv
About 1% of rows are deliberately broken (missing field or zero units) so validation
has something to find.
"""
import csv
import random
import sys
from datetime import date, timedelta

n, out = int(sys.argv[1]), sys.argv[2]
rng = random.Random(14122026)
cats = {"grocery": (1, 12), "electronics": (25, 400), "clothing": (8, 90),
        "home": (5, 150), "toys": (4, 60), "books": (6, 35)}
stores = [f"S{i:03d}" for i in range(1, 41)]
start = date(2026, 1, 1)
with open(out, "w", newline="") as f:
    w = csv.writer(f)
    w.writerow(["order_id", "date", "store", "category", "units", "unit_price"])
    for i in range(1, n + 1):
        c = rng.choice(list(cats))
        lo, hi = cats[c]
        row = [f"O{i:07d}", (start + timedelta(days=rng.randrange(334))).isoformat(),
               rng.choice(stores), c, rng.randint(1, 6), round(rng.uniform(lo, hi), 2)]
        if rng.random() < 0.01:
            k = rng.choice([2, 3, 4])
            row[k] = 0 if k == 4 else ""   # zero units, or a missing store or category
        w.writerow(row)
print(f"wrote {n} rows to {out}")
