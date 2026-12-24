"""Document management API router with idempotency and transactional outbox."""

from __future__ import annotations

from datetime import datetime
from typing import Annotated, Any, Literal

from fastapi import APIRouter, Depends, Header, HTTPException, Query, Response, status
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field
from sqlalchemy.ext.asyncio import AsyncSession

from packages.core.db import get_db_session
from packages.core.documents import (
    DocumentRecord,
    DocumentRepository,
    compute_content_hash,
)
from packages.core.idempotency import (
    IdempotencyInProgressError,
    IdempotencyPayloadMismatchError,
    IdempotencyStore,
    compute_request_hash,
)
from packages.core.outbox import OutboxRepository, current_trace_headers

router = APIRouter(prefix="/v1", tags=["documents"])

DocumentSource = Literal["cfpb_narrative", "ecfr", "sop"]

doc_repo = DocumentRepository()
outbox_repo = OutboxRepository()
idem_store = IdempotencyStore()


class DocumentCreateRequest(BaseModel):
    doc_id: str = Field(..., min_length=1, max_length=255)
    source: DocumentSource
    title: str | None = None
    content: str = Field(..., min_length=1)
    product: str | None = None
    state: str | None = Field(default=None, min_length=2, max_length=2)
    metadata: dict[str, Any] = Field(default_factory=dict)
    created_by: str = Field(default="system", min_length=1)


class DocumentReplaceRequest(BaseModel):
    source: DocumentSource
    title: str | None = None
    content: str = Field(..., min_length=1)
    product: str | None = None
    state: str | None = Field(default=None, min_length=2, max_length=2)
    metadata: dict[str, Any] = Field(default_factory=dict)
    created_by: str = Field(default="system", min_length=1)


class DocumentBatchRequest(BaseModel):
    documents: list[DocumentCreateRequest] = Field(..., min_length=1, max_length=500)


class DocumentWriteResponse(BaseModel):
    doc_id: str
    version: int
    status: str
    action: Literal["created", "replaced", "noop", "deleted"]


class DocumentVersionResponse(BaseModel):
    doc_id: str
    version: int
    source: str
    title: str | None
    content_hash: str
    status: str
    product: str | None
    state: str | None
    metadata: dict[str, Any]
    created_by: str
    created_at: datetime


def _require_idempotency_key(
    idempotency_key: Annotated[str | None, Header(alias="Idempotency-Key")] = None,
) -> str:
    if not idempotency_key or not idempotency_key.strip():
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Missing required Idempotency-Key header.",
        )
    return idempotency_key.strip()


def _to_version_response(rec: DocumentRecord) -> DocumentVersionResponse:
    return DocumentVersionResponse(
        doc_id=rec.doc_id,
        version=rec.version,
        source=rec.source,
        title=rec.title,
        content_hash=rec.content_hash,
        status=rec.status,
        product=rec.product,
        state=rec.state,
        metadata=rec.metadata,
        created_by=rec.created_by,
        created_at=rec.created_at,
    )


async def _upsert_document_in_tx(
    session: AsyncSession,
    *,
    doc_id: str,
    source: str,
    title: str | None,
    content: str,
    product: str | None,
    state: str | None,
    metadata: dict[str, Any],
    created_by: str,
) -> DocumentWriteResponse:
    content_hash = compute_content_hash(content)
    active = await doc_repo.get_active(session, doc_id, for_update=True)
    if active is not None and active.content_hash == content_hash:
        return DocumentWriteResponse(
            doc_id=doc_id,
            version=active.version,
            status=active.status,
            action="noop",
        )

    new_version = await doc_repo.next_version(session, doc_id)
    rec = await doc_repo.insert_document(
        session,
        doc_id=doc_id,
        version=new_version,
        source=source,
        title=title,
        content=content,
        content_hash=content_hash,
        status="pending",
        product=product,
        state=state,
        metadata=metadata,
        created_by=created_by,
    )
    await outbox_repo.add(
        session,
        topic="documents.upsert",
        key=doc_id,
        payload={"doc_id": doc_id, "version": new_version},
        headers=current_trace_headers(),
    )
    action: Literal["created", "replaced"] = "created" if active is None else "replaced"
    return DocumentWriteResponse(
        doc_id=rec.doc_id,
        version=rec.version,
        status=rec.status,
        action=action,
    )


IdempotencyKeyDep = Annotated[str, Depends(_require_idempotency_key)]
SessionDep = Annotated[AsyncSession, Depends(get_db_session)]


@router.post("/documents", status_code=status.HTTP_202_ACCEPTED)
async def create_document(
    body: DocumentCreateRequest,
    idempotency_key: IdempotencyKeyDep,
    session: SessionDep,
) -> Response:
    req_hash = compute_request_hash("POST", "/v1/documents", body.model_dump())

    async def _handler() -> tuple[int, dict[str, Any]]:
        active = await doc_repo.get_active(session, body.doc_id, for_update=True)
        if active is not None:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=f"Document '{body.doc_id}' already has an active version.",
            )
        res = await _upsert_document_in_tx(
            session,
            doc_id=body.doc_id,
            source=body.source,
            title=body.title,
            content=body.content,
            product=body.product,
            state=body.state,
            metadata=body.metadata,
            created_by=body.created_by,
        )
        return status.HTTP_202_ACCEPTED, res.model_dump()

    try:
        async with session.begin():
            result = await idem_store.execute(
                session,
                key=idempotency_key,
                scope="POST /v1/documents",
                request_hash=req_hash,
                handler=_handler,
            )
    except IdempotencyPayloadMismatchError as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY, detail=str(exc)
        ) from exc
    except IdempotencyInProgressError as exc:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT, detail=str(exc)
        ) from exc

    return JSONResponse(status_code=result.status_code, content=result.body)


@router.put("/documents/{doc_id}", status_code=status.HTTP_202_ACCEPTED)
async def replace_document(
    doc_id: str,
    body: DocumentReplaceRequest,
    idempotency_key: IdempotencyKeyDep,
    session: SessionDep,
) -> Response:
    req_hash = compute_request_hash("PUT", f"/v1/documents/{doc_id}", body.model_dump())

    async def _handler() -> tuple[int, dict[str, Any]]:
        res = await _upsert_document_in_tx(
            session,
            doc_id=doc_id,
            source=body.source,
            title=body.title,
            content=body.content,
            product=body.product,
            state=body.state,
            metadata=body.metadata,
            created_by=body.created_by,
        )
        code = status.HTTP_200_OK if res.action == "noop" else status.HTTP_202_ACCEPTED
        return code, res.model_dump()

    try:
        async with session.begin():
            result = await idem_store.execute(
                session,
                key=idempotency_key,
                scope=f"PUT /v1/documents/{doc_id}",
                request_hash=req_hash,
                handler=_handler,
            )
    except IdempotencyPayloadMismatchError as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY, detail=str(exc)
        ) from exc
    except IdempotencyInProgressError as exc:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT, detail=str(exc)
        ) from exc

    return JSONResponse(status_code=result.status_code, content=result.body)


@router.delete("/documents/{doc_id}", status_code=status.HTTP_202_ACCEPTED)
async def delete_document(
    doc_id: str,
    idempotency_key: IdempotencyKeyDep,
    session: SessionDep,
) -> Response:
    req_hash = compute_request_hash("DELETE", f"/v1/documents/{doc_id}", {})

    async def _handler() -> tuple[int, dict[str, Any]]:
        deleted = await doc_repo.soft_delete_active(session, doc_id)
        if deleted is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"No active document found for '{doc_id}'.",
            )
        await outbox_repo.add(
            session,
            topic="documents.delete",
            key=doc_id,
            payload={"doc_id": doc_id, "version": deleted.version},
            headers=current_trace_headers(),
        )
        res = DocumentWriteResponse(
            doc_id=deleted.doc_id,
            version=deleted.version,
            status=deleted.status,
            action="deleted",
        )
        return status.HTTP_202_ACCEPTED, res.model_dump()

    try:
        async with session.begin():
            result = await idem_store.execute(
                session,
                key=idempotency_key,
                scope=f"DELETE /v1/documents/{doc_id}",
                request_hash=req_hash,
                handler=_handler,
            )
    except IdempotencyPayloadMismatchError as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY, detail=str(exc)
        ) from exc
    except IdempotencyInProgressError as exc:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT, detail=str(exc)
        ) from exc

    return JSONResponse(status_code=result.status_code, content=result.body)


@router.get("/documents", response_model=list[DocumentVersionResponse])
async def list_documents(
    session: SessionDep,
    source: DocumentSource | None = None,
    doc_status: Annotated[
        Literal["pending", "active", "superseded", "deleted", "failed"] | None,
        Query(alias="status"),
    ] = None,
    limit: Annotated[int, Query(ge=1, le=500)] = 50,
    offset: Annotated[int, Query(ge=0)] = 0,
) -> list[DocumentVersionResponse]:
    docs = await doc_repo.list_documents(
        session,
        source=source,
        status=doc_status,
        limit=limit,
        offset=offset,
    )
    return [_to_version_response(d) for d in docs]


@router.get(
    "/documents/{doc_id}/versions", response_model=list[DocumentVersionResponse]
)
async def list_document_versions(
    doc_id: str,
    session: SessionDep,
) -> list[DocumentVersionResponse]:
    versions = await doc_repo.list_versions(session, doc_id)
    if not versions:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"No versions found for '{doc_id}'.",
        )
    return [_to_version_response(v) for v in versions]


@router.post("/documents:batch", status_code=status.HTTP_202_ACCEPTED)
async def batch_upsert_documents(
    body: DocumentBatchRequest,
    idempotency_key: IdempotencyKeyDep,
    session: SessionDep,
) -> Response:
    req_hash = compute_request_hash("POST", "/v1/documents:batch", body.model_dump())

    async def _handler() -> tuple[int, dict[str, Any]]:
        results: list[dict[str, Any]] = []
        for item in body.documents:
            res = await _upsert_document_in_tx(
                session,
                doc_id=item.doc_id,
                source=item.source,
                title=item.title,
                content=item.content,
                product=item.product,
                state=item.state,
                metadata=item.metadata,
                created_by=item.created_by,
            )
            results.append(res.model_dump())
        return status.HTTP_202_ACCEPTED, {"count": len(results), "results": results}

    try:
        async with session.begin():
            result = await idem_store.execute(
                session,
                key=idempotency_key,
                scope="POST /v1/documents:batch",
                request_hash=req_hash,
                handler=_handler,
            )
    except IdempotencyPayloadMismatchError as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY, detail=str(exc)
        ) from exc
    except IdempotencyInProgressError as exc:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT, detail=str(exc)
        ) from exc

    return JSONResponse(status_code=result.status_code, content=result.body)
