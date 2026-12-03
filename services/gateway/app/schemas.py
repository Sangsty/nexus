"""API request/response contracts."""

import uuid
from datetime import datetime
from typing import Annotated

from pydantic import BaseModel, ConfigDict, EmailStr, Field

from app.models import TaskStatus, TaskType


class UserCreate(BaseModel):
    email: EmailStr
    password: Annotated[str, Field(min_length=8, max_length=128)]


class UserOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)
    id: uuid.UUID
    email: EmailStr
    created_at: datetime


class Token(BaseModel):
    access_token: str
    token_type: str = "bearer"
    expires_in: int


class DocumentOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)
    id: uuid.UUID
    filename: str
    content_type: str
    size_bytes: int
    sha256: str
    created_at: datetime


class TaskCreate(BaseModel):
    document_id: uuid.UUID
    type: TaskType
    params: dict = Field(default_factory=dict, description="e.g. {'question': '...'} for qa tasks")


class TaskOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)
    id: uuid.UUID
    document_id: uuid.UUID
    type: TaskType
    params: dict
    status: TaskStatus
    attempts: int
    error: str | None
    created_at: datetime
    updated_at: datetime


class Page[T](BaseModel):
    items: list[T]
    limit: int
    offset: int
