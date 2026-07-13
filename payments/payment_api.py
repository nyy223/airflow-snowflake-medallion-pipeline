import random
import threading
import time
import uuid
from datetime import datetime, timezone

from fastapi import FastAPI, Query

app = FastAPI(title="Fake Payment Transactions API")

# in-memory "database" of transactions
_transactions = []
_lock = threading.Lock()

CUSTOMERS = [f"C{1000+i}" for i in range(500)]
CURRENCIES = ["USD", "IDR", "SGD"]
STATUS = ["SUCCESS", "FAILED", "PENDING"]
STATUS_WEIGHTS = [0.85, 0.1, 0.05]


def _make_transaction():
    return {
        "transaction_id": str(uuid.uuid4()),
        "customer_id": random.choice(CUSTOMERS),
        "amount": round(random.uniform(10, 2000), 2),
        "currency": random.choice(CURRENCIES),
        "status": random.choices(STATUS, weights=STATUS_WEIGHTS)[0],
        "created_at": datetime.now(timezone.utc).isoformat(),
    }


def _background_generator():
    while True:
        with _lock:
            for _ in range(random.randint(1, 5)):
                _transactions.append(_make_transaction())
        time.sleep(random.uniform(3, 8))


@app.on_event("startup")
def startup():
    # seed some historical data so there's something to backfill on first run
    now = datetime.now(timezone.utc)
    with _lock:
        for _ in range(200):
            txn = _make_transaction()
            _transactions.append(txn)
    threading.Thread(target=_background_generator, daemon=True).start()


@app.get("/health")
def health():
    return {"status": "ok", "total_transactions": len(_transactions)}


@app.get("/transactions")
def get_transactions(since: str = Query(default=None, description="ISO timestamp watermark")):
    with _lock:
        if since is None:
            return {"count": len(_transactions), "data": list(_transactions)}
        since_dt = datetime.fromisoformat(since)
        filtered = [t for t in _transactions
                    if datetime.fromisoformat(t["created_at"]) > since_dt]
        return {"count": len(filtered), "data": filtered}
