#!/usr/bin/env python3
import sqlite3

conn = sqlite3.connect("/work/orders.sqlite")
conn.execute("drop table if exists orders")
conn.execute("""
create table orders (
  order_id integer primary key,
  order_date text,
  store text,
  amount integer,
  status text,
  updated_at text
)
""")
conn.executemany(
    "insert into orders values (?,?,?,?,?,?)",
    [
        (1, "2026-01-01", "A", 100, "paid", "2026-01-01 09:00"),
        (2, "2026-01-01", "A", 50, "paid", "2026-01-01 09:05"),
        (3, "2026-01-01", "B", 90, "canceled", "2026-01-01 09:05"),
        (4, "2026-01-01", "A", 25, "paid", "2026-01-01 09:05"),
    ],
)
conn.commit()
conn.close()
print("seeded sqlite orders")
