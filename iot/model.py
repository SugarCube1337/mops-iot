from uuid import UUID, uuid4

from pydantic import BaseModel, ConfigDict, Field


class Packet(BaseModel):
    model_config = ConfigDict(extra="forbid")
    message_id: UUID = Field(default_factory=uuid4)
    device_id: int = Field(strict=True, gt=0, le=2**31 - 1)
    A: float = Field(strict=True, allow_inf_nan=False)


class Event(Packet):
    message_id: UUID
    seq: int = Field(strict=True, gt=0, le=2**63 - 1)
