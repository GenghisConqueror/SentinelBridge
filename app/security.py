import os
import secrets
import logging

from datetime import datetime, timezone

from dotenv import load_dotenv
from fastapi import Header, HTTPException

load_dotenv()

logger = logging.getLogger("SentinelBridge.Security")

BRIDGE_API_KEY = os.getenv("BRIDGE_API_KEY", "")

MAX_REQUEST_AGE_SECONDS = int(
    os.getenv("MAX_REQUEST_AGE_SECONDS", "300")
)

MAX_FUTURE_SKEW_SECONDS = int(
    os.getenv("MAX_FUTURE_SKEW_SECONDS", "30")
)


if (
    len(BRIDGE_API_KEY) < 32
    or BRIDGE_API_KEY.startswith("REPLACE_")
):
    raise RuntimeError(
        "BRIDGE_API_KEY is missing or invalid"
    )


def authenticate_request(
    x_api_key: str | None = Header(default=None)
):

    if not x_api_key:
        logger.warning("Request missing API key")

        raise HTTPException(
            status_code=401,
            detail="Authentication required"
        )

    if not secrets.compare_digest(
        x_api_key.encode("utf-8"),
        BRIDGE_API_KEY.encode("utf-8")
    ):
        logger.warning("Invalid API key")

        raise HTTPException(
            status_code=401,
            detail="Invalid credentials"
        )


def validate_request_timestamp(
    x_request_timestamp: str | None = Header(default=None)
):

    if not x_request_timestamp:

        raise HTTPException(
            status_code=400,
            detail="Request timestamp required"
        )

    try:

        request_time = datetime.fromisoformat(
            x_request_timestamp.replace("Z", "+00:00")
        )

        if request_time.tzinfo is None:
            raise ValueError("Timezone required")

        current_time = datetime.now(timezone.utc)

        age = (
            current_time - request_time
        ).total_seconds()

    except (ValueError, OverflowError):

        raise HTTPException(
            status_code=400,
            detail="Invalid request timestamp"
        )

    if age > MAX_REQUEST_AGE_SECONDS:

        logger.warning("Stale request rejected")

        raise HTTPException(
            status_code=400,
            detail="Request timestamp expired"
        )

    if age < -MAX_FUTURE_SKEW_SECONDS:

        logger.warning("Future request rejected")

        raise HTTPException(
            status_code=400,
            detail="Request timestamp is in the future"
        )