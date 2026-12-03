import hashlib
import uuid
from typing import Annotated

from fastapi import APIRouter, HTTPException, Query, Response, UploadFile, status
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError

from app.deps import CurrentUser, SessionDep, SettingsDep, StoreDep
from app.models import Document
from app.ratelimit import rate_limit
from app.schemas import DocumentOut, Page

router = APIRouter(prefix="/v1/documents", tags=["documents"])

PDF_MAGIC = b"%PDF-"


@router.post(
    "",
    response_model=DocumentOut,
    status_code=status.HTTP_201_CREATED,
    dependencies=[rate_limit("uploads", "rate_limit_uploads_per_minute")],
)
async def upload_document(
    file: UploadFile,
    user: CurrentUser,
    session: SessionDep,
    store: StoreDep,
    settings: SettingsDep,
    response: Response,
) -> Document:
    content_type = (file.content_type or "").split(";")[0].strip()
    if content_type not in settings.allowed_content_types:
        raise HTTPException(status.HTTP_415_UNSUPPORTED_MEDIA_TYPE, f"Unsupported type: {content_type}")

    # Read at most limit+1 bytes so an oversized upload can't exhaust memory.
    data = await file.read(settings.max_upload_bytes + 1)
    if len(data) > settings.max_upload_bytes:
        raise HTTPException(status.HTTP_413_CONTENT_TOO_LARGE, "File too large")
    if not data:
        raise HTTPException(status.HTTP_422_UNPROCESSABLE_CONTENT, "Empty file")
    if content_type == "application/pdf" and not data.startswith(PDF_MAGIC):
        raise HTTPException(status.HTTP_422_UNPROCESSABLE_CONTENT, "Declared PDF but content is not a PDF")

    sha256 = hashlib.sha256(data).hexdigest()
    owner_id = user.id  # capture now: ORM objects expire on rollback

    # Content-addressed dedupe: the same user uploading the same bytes gets the existing document.
    existing = (
        await session.execute(
            select(Document).where(Document.owner_id == owner_id, Document.sha256 == sha256)
        )
    ).scalar_one_or_none()
    if existing:
        response.status_code = status.HTTP_200_OK
        return existing

    doc_id = uuid.uuid4()
    key = f"documents/{owner_id}/{doc_id}/original"
    # Upload first, then commit metadata. A crash in between leaves an orphan object
    # (harmless, swept by a bucket lifecycle rule) instead of a row pointing at nothing.
    await store.put(key, data, content_type)

    doc = Document(
        id=doc_id,
        owner_id=owner_id,
        filename=(file.filename or "upload")[:512],
        content_type=content_type,
        size_bytes=len(data),
        sha256=sha256,
        s3_key=key,
    )
    session.add(doc)
    try:
        await session.commit()
    except IntegrityError:  # concurrent upload of identical bytes won the race
        await session.rollback()
        response.status_code = status.HTTP_200_OK
        return (
            await session.execute(
                select(Document).where(Document.owner_id == owner_id, Document.sha256 == sha256)
            )
        ).scalar_one()
    return doc


@router.get("", response_model=Page[DocumentOut])
async def list_documents(
    user: CurrentUser,
    session: SessionDep,
    limit: Annotated[int, Query(ge=1, le=100)] = 20,
    offset: Annotated[int, Query(ge=0)] = 0,
) -> dict:
    rows = (
        (
            await session.execute(
                select(Document)
                .where(Document.owner_id == user.id)
                .order_by(Document.created_at.desc())
                .limit(limit)
                .offset(offset)
            )
        )
        .scalars()
        .all()
    )
    return {"items": rows, "limit": limit, "offset": offset}


@router.get("/{document_id}", response_model=DocumentOut)
async def get_document(document_id: uuid.UUID, user: CurrentUser, session: SessionDep) -> Document:
    doc = await session.get(Document, document_id)
    # 404 (not 403) for other users' documents: don't reveal that the ID exists.
    if doc is None or doc.owner_id != user.id:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "Document not found")
    return doc
