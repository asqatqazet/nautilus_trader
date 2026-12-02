"""Durable correlation for a venue which does not accept a client order ID."""
import sqlite3
from pathlib import Path


class OrderJournal:
    def __init__(self, path, account):
        dest = Path(path).expanduser()
        dest.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.db = sqlite3.connect(dest)
        self.account = account
        with self.db:
            self.db.execute("""CREATE TABLE IF NOT EXISTS orders (
                account TEXT NOT NULL, client TEXT NOT NULL, venue TEXT,
                active INTEGER NOT NULL DEFAULT 1,
                PRIMARY KEY(account, client), UNIQUE(account, venue))""")

    def reserve(self, client):
        with self.db:
            cur = self.db.execute(
                "INSERT INTO orders(account, client) VALUES (?, ?) ON CONFLICT(account,client) DO NOTHING",
                (self.account, client),
            )
        return cur.rowcount == 1

    def acknowledge(self, client, venue):
        with self.db:
            self.db.execute("UPDATE orders SET venue=? WHERE account=? AND client=?",
                            (venue, self.account, client))

    def finish(self, client):
        with self.db:
            self.db.execute("UPDATE orders SET active=0 WHERE account=? AND client=?",
                            (self.account, client))

    def venue(self, client):
        row = self.db.execute("SELECT venue FROM orders WHERE account=? AND client=?",
                              (self.account, client)).fetchone()
        return row[0] if row else None

    def client(self, venue):
        row = self.db.execute("SELECT client FROM orders WHERE account=? AND venue=?",
                              (self.account, venue)).fetchone()
        return row[0] if row else None

    def active(self):
        return self.db.execute("SELECT client, venue FROM orders WHERE account=? AND active=1",
                               (self.account,)).fetchall()

    def close(self):
        self.db.close()
