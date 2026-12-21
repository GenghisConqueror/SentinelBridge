from datetime import datetime
from typing import Any, Literal

from pydantic import (
    BaseModel,
    Field,
    ConfigDict,
    AwareDatetime
)


class EventRequest(BaseModel):

    model_config = ConfigDict(extra="forbid")

    protocol_version: Literal["1.0"]

    event_id: str = Field(
        min_length=1,
        max_length=128
    )

    event_type: str = Field(
        min_length=1,
        max_length=64
    )

    timestamp: AwareDatetime

    source: str = Field(
        min_length=1,
        max_length=64
    )

    payload: dict[str, Any]


class AnalysisResponse(BaseModel):

    model_config = ConfigDict(extra="forbid")

    protocol_version: Literal["1.0"]

    event_id: str

    status: Literal["analysed"]

    anomaly_detected: bool

    risk_score: float = Field(
        ge=0.0,
        le=1.0
    )

    classification: str

    analysed_at: AwareDatetime