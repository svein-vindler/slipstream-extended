"""Synthetic Personal HTTP -> real morning/store/index bytes for Python and MCP tests."""
from __future__ import annotations

import argparse
import base64
import json
import os
import socket
import sys
from contextlib import redirect_stderr, redirect_stdout
from datetime import UTC, datetime
from io import StringIO
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
from urllib.parse import urlsplit

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pipeline.night_followup import run_morning  # noqa: E402
from pipeline.r2_store import R2Store  # noqa: E402
from pipeline.sources.garmin_personal import PersonalGarmin  # noqa: E402
from scripts.benchmark_health_reuse import HealthClient  # noqa: E402


class Response:
    def __init__(self, payload, *, token=False):
        self.status_code = 200
        self.body = b"synthetic-token" if token else json.dumps(payload).encode()
        self.headers = {"Content-Type": "text/plain" if token else "application/json",
                        "Content-Length": str(len(self.body))}

    def iter_content(self, chunk_size=8192):
        yield self.body

    def close(self):
        pass


class PersonalHTTP:
    """Only the existing Personal token, account, HRV and heart-rate boundaries."""
    def __init__(self, day, previous, average):
        self.day, self.previous, self.average = day, previous, average
        self.hrv_dates = []

    def request(self, method, url, **kwargs):
        location = urlsplit(url)
        if location.scheme != "https" or location.netloc != "personal.connectapi.garmin.com":
            raise AssertionError("Unexpected synthetic Personal host")
        if kwargs["allow_redirects"] is not False:
            raise AssertionError("Redirects must remain disabled")
        path = location.path
        if method == "POST" and path == "/personalapitoken-service/personal-api/personal-api-key/token":
            return Response(None, token=True)
        if method == "GET" and path == "/userprofile-service/userprofile/settings":
            return Response({"displayName": "synthetic-account"})
        if method == "GET" and path == "/hrv-service/hrv/" + self.day:
            self.hrv_dates.append(self.day)
            return Response({"hrvSummary": {"calendarDate": self.day, "lastNightAvg": self.average},
                             "hrvReadings": [
                                 {"readingTimeGMT": self.previous + "T22:05:00", "hrvValue": self.average - 1},
                                 {"readingTimeGMT": self.previous + "T22:10:00", "hrvValue": self.average + 1}]})
        if method == "GET" and path == "/wellness-service/wellness/dailyHeartRate":
            day = kwargs["params"]["date"]
            return Response({"calendarDate": day, "heartRateValues": []})
        raise AssertionError("Unexpected synthetic Personal route")


def build_contract(*, repeat=True):
    """Two real morning invocations five days apart, then an unchanged repeat."""
    storage = HealthClient()
    snapshots = []
    before_cwd = Path.cwd()
    safe_env = {name: os.environ[name] for name in ("SYSTEMROOT", "TEMP", "TMP", "TMPDIR") if name in os.environ}
    safe_env.update(GITHUB_EVENT_NAME="schedule", HEALTH_TIMEZONE="Europe/Oslo")

    def no_network(*args, **kwargs):
        raise AssertionError("External network is forbidden in the morning contract")

    with TemporaryDirectory(prefix="personal-hrv-morning-") as directory, \
            patch.dict(os.environ, safe_env, clear=True), patch("tempfile.tempdir", directory), \
            patch.object(socket.socket, "connect", no_network), patch.object(socket, "create_connection", no_network), \
            redirect_stdout(StringIO()), redirect_stderr(StringIO()):
        try:
            os.chdir(directory)
            phases = [
                ("first", "2026-10-25", "2026-10-24", 47),
                ("after_five_days", "2026-10-30", "2026-10-29", 51),
            ]
            if repeat:
                phases.append(("repeat", "2026-10-30", "2026-10-29", 51))
            for name, day, previous, average in phases:
                http = PersonalHTTP(day, previous, average)
                client = PersonalGarmin("synthetic-key", expected_account="synthetic-account", session=http)
                report = run_morning(store=R2Store(client=storage, bucket="synthetic-morning"),
                                     login=lambda client=client: client,
                                     now=datetime.fromisoformat(day).replace(hour=7, tzinfo=UTC))
                snapshots.append({"name": name, "wake_date": day, "hrv_dates": http.hrv_dates,
                                  "report": report, "objects": {
                                      key: {"base64": base64.b64encode(value["Body"]).decode("ascii"),
                                            "content_type": value.get("ContentType", "application/json"),
                                            "content_encoding": value.get("ContentEncoding"),
                                            "etag": storage._etag(value["Body"])}
                                      for key, value in storage.objects.items()}})
        finally:
            os.chdir(before_cwd)
    return {"schema_version": 1, "synthetic": True, "snapshots": snapshots}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    payload = build_contract()
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(payload, sort_keys=True), encoding="utf-8")


if __name__ == "__main__":
    main()
