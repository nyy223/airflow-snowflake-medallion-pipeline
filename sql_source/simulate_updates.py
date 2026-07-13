"""
Simulates ongoing changes in the two "on-prem" SQL Server databases,
every 10 minutes:

  - customers_db: occasionally inserts a brand-new customer, and updates
    the email/city of a few existing customers (simulating CDC-style
    change data you'd need to capture)
  - inventory_db: adjusts stock_quantity for a handful of products
    (simulating real inventory movement)

Requires: pip install pymssql

Usage:
    python simulate_updates.py --once     # run a single update cycle (testing)
    python simulate_updates.py            # loop forever, every 10 minutes
"""

import argparse
import random
import time
import uuid

import pymssql

CUSTOMERS_CONN = dict(server="localhost", port=1433, user="sa",
                       password="YourStrong!Passw0rd", database="CustomersDB")
INVENTORY_CONN = dict(server="localhost", port=1434, user="sa",
                       password="YourStrong!Passw0rd", database="InventoryDB")

CITIES = ["Surabaya", "Jakarta", "Bandung", "Medan", "Makassar"]


def update_customers():
    conn = pymssql.connect(**CUSTOMERS_CONN)
    cur = conn.cursor()

    # 20% chance: insert a brand-new customer
    if random.random() < 0.2:
        new_id = f"C{uuid.uuid4().hex[:8]}"
        cur.execute(
            "INSERT INTO dbo.Customers (customer_id, full_name, email, city, signup_date, updated_at) "
            "VALUES (%s, %s, %s, %s, SYSUTCDATETIME(), SYSUTCDATETIME())",
            (new_id, f"Customer {new_id}", f"{new_id}@example.com", random.choice(CITIES))
        )
        print(f"[customers_db] inserted new customer {new_id}")

    # update city/email for a few random existing customers (simulate profile changes)
    cur.execute("SELECT TOP 5 customer_id FROM dbo.Customers ORDER BY NEWID()")
    for (cust_id,) in cur.fetchall():
        cur.execute(
            "UPDATE dbo.Customers SET city = %s, updated_at = SYSUTCDATETIME() WHERE customer_id = %s",
            (random.choice(CITIES), cust_id)
        )
    print("[customers_db] updated 5 existing customer records")

    conn.commit()
    conn.close()


def update_inventory():
    conn = pymssql.connect(**INVENTORY_CONN)
    cur = conn.cursor()

    cur.execute("SELECT product_id, stock_quantity FROM dbo.Inventory ORDER BY NEWID() OFFSET 0 ROWS FETCH NEXT 10 ROWS ONLY")
    rows = cur.fetchall()
    for product_id, stock in rows:
        delta = random.randint(-15, 25)  # sales deplete stock, restocks add
        new_stock = max(0, stock + delta)
        cur.execute(
            "UPDATE dbo.Inventory SET stock_quantity = %s, updated_at = SYSUTCDATETIME() WHERE product_id = %s",
            (new_stock, product_id)
        )
    print(f"[inventory_db] adjusted stock for {len(rows)} products")

    conn.commit()
    conn.close()


def run_cycle():
    update_customers()
    update_inventory()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--once", action="store_true", help="run a single cycle then exit")
    args = parser.parse_args()

    if args.once:
        run_cycle()
        return

    while True:
        run_cycle()
        time.sleep(600)  # 10 minutes


if __name__ == "__main__":
    main()
