import os
import secrets
import sqlite3
import logging
import psycopg

from contextlib import asynccontextmanager

from dotenv import load_dotenv

from fastapi import (
    FastAPI,
    Depends,
    Header,
    HTTPException,
    Response,
    Request
)

from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field, ConfigDict

from app.schemas import EventRequest

from app.security import (
    authenticate_request,
    validate_request_timestamp,
    BRIDGE_API_KEY
)

from app.middleware import RequestSizeMiddleware
from app import buffer

load_dotenv()

logging.basicConfig(level=logging.INFO)

logger = logging.getLogger("SentinelBridge.Broker")

CONSUMER_API_KEY = os.getenv("ML_API_KEY", "")

if (
    len(CONSUMER_API_KEY) < 32
    or CONSUMER_API_KEY.startswith("REPLACE_")
    or CONSUMER_API_KEY == BRIDGE_API_KEY
):

    raise RuntimeError(
        "Invalid consumer API key configuration"
    )


def authenticate_consumer(
    x_api_key: str | None = Header(default=None)
):

    if not x_api_key or not secrets.compare_digest(
        x_api_key.encode("utf-8"),
        CONSUMER_API_KEY.encode("utf-8")
    ):

        raise HTTPException(
            status_code=401,
            detail="Invalid consumer credentials"
        )


class LeaseRequest(BaseModel):

    model_config = ConfigDict(extra="forbid")

    message_id: str = Field(
        min_length=1,
        max_length=64
    )

    lease_token: str = Field(
        min_length=32,
        max_length=128
    )


@asynccontextmanager
async def lifespan(app: FastAPI):

    buffer.initialize_database()

    logger.info("Delivery buffer initialized")

    yield


app = FastAPI(
    title="SentinelBridge",
    version="0.2.0",
    description="Independent communication middleware",
    lifespan=lifespan
)

app.add_middleware(RequestSizeMiddleware)


PRODUCER_AUTH = [
    Depends(authenticate_request),
    Depends(validate_request_timestamp)
]

CONSUMER_AUTH = [
    Depends(authenticate_consumer),
    Depends(validate_request_timestamp)
]


@app.exception_handler(psycopg.Error)
@app.exception_handler(sqlite3.Error)
async def database_error(
    request: Request,
    exc: Exception
):

    logger.error("Delivery buffer unavailable")

    return JSONResponse(
        status_code=503,
        content={
            "detail": "Delivery buffer unavailable"
        }
    )

@app.get("/")
def root():

    return {
        "service": "SentinelBridge",
        "version": "0.2.0",
        "mode": "push-pull",
        "status": "running"
    }


@app.get("/health")
def health():

    return {
        "status": "healthy",
        "mode": "push-pull"
    }


@app.get("/version")
def version():

    return {
        "application_version": "0.2.0",
        "protocol_version": "1.0"
    }


@app.post(
    "/api/v1/events",
    status_code=202,
    dependencies=PRODUCER_AUTH
)
def publish(
    event: EventRequest,
    response: Response
):

    receipt = buffer.publish_event(
        event.model_dump(mode="json")
    )

    if receipt["duplicate"]:

        response.status_code = 200

    logger.info(
        "Event accepted: %r",
        event.event_id
    )

    return receipt


@app.post(
    "/api/v1/events/claim",
    dependencies=CONSUMER_AUTH
)
def claim():

    return {
        "message": buffer.claim_event()
    }


@app.post(
    "/api/v1/events/ack",
    dependencies=CONSUMER_AUTH
)
def acknowledge(request: LeaseRequest):

    receipt = buffer.settle_event(
        request.message_id,
        request.lease_token,
        acknowledged=True
    )

    logger.info(
        "Message acknowledged: %r",
        request.message_id
    )

    return receipt


@app.post(
    "/api/v1/events/fail",
    dependencies=CONSUMER_AUTH
)
def fail(request: LeaseRequest):

    return buffer.settle_event(
        request.message_id,
        request.lease_token,
        acknowledged=False
    )
