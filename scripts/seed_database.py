from __future__ import annotations

from db.seed import database_counts, seed_database


def main() -> None:
    inserted = seed_database()
    counts = database_counts()
    print(f"Inserted seed rows: {inserted}")
    print(f"Current reference-data counts: {counts}")


if __name__ == "__main__":
    main()
