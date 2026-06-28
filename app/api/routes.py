# app/api/routes.py
from fastapi import APIRouter, Depends, Header, HTTPException, Response
from sqlalchemy.orm import Session
from app.api.deps import require_token, db_session
from app.schemas import SendRequest, SendResponse
from app.repositories import notifications as nrepo, idempotency as irepo
from app.templates_engine import TemplateEngine, TemplateNotFound

router = APIRouter(prefix="/v1")
_engine = TemplateEngine()


@router.post("/notifications", response_model=SendResponse)
def send(req: SendRequest, response: Response,
         _token: str = Depends(require_token),
         idempotency_key: str = Header(...),
         session: Session = Depends(db_session)):
    existing = irepo.get(session, idempotency_key)
    if existing:
        response.status_code = 200
        return existing.response_snapshot
    try:
        payload = _engine.render(req.channel.value, req.template_id, req.template_ver, req.data)
    except TemplateNotFound:
        raise HTTPException(status_code=422, detail="unknown template")
    n = nrepo.create_with_outbox(
        session, channel=req.channel.value, recipient=req.recipient,
        template_id=req.template_id, template_ver=req.template_ver, payload=payload,
        idempotency_key=idempotency_key,
        response_builder=lambda nid: {"id": nid, "status": "queued"})
    session.commit()
    response.status_code = 202
    return {"id": n.id, "status": "queued"}


@router.get("/notifications/{notification_id}", response_model=SendResponse)
def status(notification_id: str, _token: str = Depends(require_token),
           session: Session = Depends(db_session)):
    n = nrepo.get(session, notification_id)
    if not n:
        raise HTTPException(status_code=404, detail="not found")
    return {"id": n.id, "status": n.status}
