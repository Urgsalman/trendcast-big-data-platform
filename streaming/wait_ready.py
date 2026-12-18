"""Bounded wait for an observed consumer heartbeat or complete session."""

import argparse
from contextlib import closing
from datetime import datetime, timezone, date
import json
import sqlite3
from streaming.test_db import Reader
import time


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--session")
    args = parser.parse_args()
    deadline = time.monotonic() + 180
    while time.monotonic() < deadline:
        try:
            with closing(Reader()) as db:
                if args.session:
                    row = db.execute(
                        "SELECT config FROM sessions WHERE replay_id=?", (args.session,)
                    ).fetchone()
                    if row:
                        config = json.loads(row[0])
                        expected = (
                            date.fromisoformat(config["end"])
                            - date.fromisoformat(config["start"])
                        ).days + 1
                        count = db.execute(
                            "SELECT count(*) FROM decisions WHERE replay_id=?",
                            (args.session,),
                        ).fetchone()[0]
                        if count == expected:
                            print(
                                f"{args.session}: {count}/{expected} decisions persisted"
                            )
                            return
                else:
                    row = db.execute(
                        "SELECT heartbeat FROM consumer_state WHERE id=1"
                    ).fetchone()
                    if (
                        row
                        and (
                            datetime.now(timezone.utc) - datetime.fromisoformat(row[0])
                        ).total_seconds()
                        < 15
                    ):
                        print("Consumer and models initialized")
                        return
        except sqlite3.Error:
            pass
        time.sleep(1)
    raise TimeoutError("Consumer/session did not become ready within 180 seconds")


if __name__ == "__main__":
    main()
