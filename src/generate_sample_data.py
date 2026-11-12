"""Generate small raw sales extracts (CSV) as they would land in S3 raw.

Usage: python src/generate_sample_data.py --out data/raw
"""
import argparse, csv, os, random
from datetime import date, timedelta

REGIONS = ["AP-South", "AP-North", "EU-West", "US-East"]
CHANNELS = ["web", "mobile", "store"]

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--out", default="data/raw")
    parser.add_argument("--rows", type=int, default=150)
    parser.add_argument("--seed", type=int, default=11)
    args = parser.parse_args()
    rng = random.Random(args.seed)
    os.makedirs(args.out, exist_ok=True)
    start = date(2026, 1, 1)
    path = os.path.join(args.out, "sales.csv")
    with open(path, "w", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh)
        writer.writerow(["sale_id", "customer_id", "region", "channel",
                         "quantity", "unit_price", "sale_date"])
        for i in range(1, args.rows + 1):
            day = start + timedelta(days=rng.randint(0, 59))
            writer.writerow([f"S{i:05d}", f"C{rng.randint(1, 40):03d}",
                             rng.choice(REGIONS), rng.choice(CHANNELS),
                             rng.randint(1, 5),
                             round(rng.uniform(199, 9999), 2),
                             day.isoformat()])
    print(f"Wrote {args.rows} rows -> {path}")

if __name__ == "__main__":
    main()
