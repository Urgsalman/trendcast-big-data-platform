"""Query the serving DB inside Linux; avoid cross-OS WAL access from Windows."""

import json
import subprocess


class Reader:
    def execute(self, query, params=()):
        code = "import sqlite3,json,sys; from contextlib import closing;\nwith closing(sqlite3.connect('file:/app/shared_data/replay/replay.sqlite3?mode=ro',uri=True)) as db: print(json.dumps(db.execute(sys.argv[1],json.loads(sys.argv[2])).fetchall()))"
        result = subprocess.run(
            [
                "docker",
                "exec",
                "trendcast-dashboard-validation-dashboard-1",
                "python",
                "-c",
                code,
                query,
                json.dumps(params),
            ],
            capture_output=True,
            text=True,
            check=True,
        )
        self.rows = json.loads(result.stdout)
        return self

    def fetchone(self):
        return self.rows[0] if self.rows else None

    def fetchall(self):
        return self.rows

    def close(self):
        pass
