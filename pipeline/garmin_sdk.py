"""Reviewed SDK provenance values, also usable by offline backup-only readers."""

CURRENT_SDK_VERSION = "0.3.22"
STORED_SDK_VERSIONS = ("0.3.17", "0.3.20", CURRENT_SDK_VERSION, "mixed")


class GuardedEmptyDailyHrv(dict):
    """Empty SDK JSON tagged locally with the request date of a guarded HTTP 204."""

    __slots__ = ("day",)

    def __init__(self, day: str):
        super().__init__()
        self.day = day
