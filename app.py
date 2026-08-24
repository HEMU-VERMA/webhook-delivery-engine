from __future__ import annotations
import hmac
import hashlib
import time
import uuid
import json
from datetime import datetime, timezone
from enum import Enum
from typing import Dict, Any
import httpx
from fastapi import FastAPI, HTTPException, status, Depends, BackgroundTasks
from pydantic import BaseModel, HttpUrl
from sqlalchemy import create_engine, Column, String, Integer, DateTime, Text
from sqlalchemy.orm import declarative_base, sessionmaker, Session

DATABASE_URL = "sqlite:///./webhooks.db"
engine = create_engine(DATABASE_URL, connect_args={"check_same_thread": False})
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)
Base = declarative_base()

class DeliveryStatus(str, Enum):
    PENDING = "PENDING"
    DELIVERED = "DELIVERED"
    RETRYING = "RETRYING"
    DEAD_LETTER = "DEAD_LETTER"

class WebhookEvent(Base):
    __tablename__ = "webhook_events"
    id = Column(String, primary_key=True, default=lambda: str(uuid.uuid4()))
    target_url = Column(String, nullable=False)
    secret_key = Column(String, nullable=False)
    event_type = Column(String, nullable=False)
    payload_json = Column(Text, nullable=False)
    status = Column(String, default=DeliveryStatus.PENDING.value)
    attempts = Column(Integer, default=0)
    max_attempts = Column(Integer, default=3)
    last_error = Column(Text, nullable=True)
    created_at = Column(DateTime, default=lambda: datetime.now(timezone.utc))
    updated_at = Column(DateTime, default=lambda: datetime.now(timezone.utc), onupdate=lambda: datetime.now(timezone.utc))

Base.metadata.create_all(bind=engine)

def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()

def sign_payload(payload_str: str, secret: str, timestamp: int) -> str:
    signature_payload = f"t={timestamp},{payload_str}"
    computed_signature = hmac.new(
        secret.encode("utf-8"),
        signature_payload.encode("utf-8"),
        hashlib.sha256
    ).hexdigest()
    return f"t={timestamp},v1={computed_signature}"

def dispatch_event_task(event_id: str):
    db: Session = SessionLocal()
    try:
        event = db.query(WebhookEvent).filter(WebhookEvent.id == event_id).first()
        if not event:
            return

        timestamp = int(time.time())
        signature_header = sign_payload(event.payload_json, event.secret_key, timestamp)
        headers = {
            "Content-Type": "application/json",
            "Stripe-Signature": signature_header,
            "User-Agent": "Stripe-Webhook-Engine/1.0"
        }

        while event.attempts < event.max_attempts:
            event.attempts += 1
            try:
                with httpx.Client(timeout=3.0) as client:
                    resp = client.post(event.target_url, content=event.payload_json, headers=headers)
                    if 200 <= resp.status_code < 300:
                        event.status = DeliveryStatus.DELIVERED.value
                        event.last_error = None
                        db.commit()
                        return
                    else:
                        event.last_error = f"HTTP {resp.status_code}: {resp.text}"
            except Exception as exc:
                event.last_error = str(exc)

            event.status = DeliveryStatus.RETRYING.value
            db.commit()
            time.sleep(0.1 * (2 ** (event.attempts - 1)))

        event.status = DeliveryStatus.DEAD_LETTER.value
        db.commit()
    finally:
        db.close()

class EmitWebhookRequest(BaseModel):
    target_url: HttpUrl
    secret_key: str
    event_type: str
    payload: Dict[str, Any]

app = FastAPI(title="Stripe Webhook Delivery Engine")

@app.post("/events/emit", status_code=status.HTTP_202_ACCEPTED)
def emit_webhook(
    req: EmitWebhookRequest,
    background_tasks: BackgroundTasks,
    db: Session = Depends(get_db)
):
    event = WebhookEvent(
        target_url=str(req.target_url),
        secret_key=req.secret_key,
        event_type=req.event_type,
        payload_json=json.dumps(req.payload),
        status=DeliveryStatus.PENDING.value
    )
    db.add(event)
    db.commit()
    db.refresh(event)

    background_tasks.add_task(dispatch_event_task, event.id)
    return {"event_id": event.id, "status": "QUEUED"}

@app.get("/events/{event_id}")
def get_event_status(event_id: str, db: Session = Depends(get_db)):
    event = db.query(WebhookEvent).filter(WebhookEvent.id == event_id).first()
    if not event:
        raise HTTPException(status_code=404, detail="Event not found")
    return {
        "event_id": event.id,
        "status": event.status,
        "attempts": event.attempts,
        "last_error": event.last_error
    }

@app.post("/events/{event_id}/replay", status_code=status.HTTP_202_ACCEPTED)
def replay_event(event_id: str, background_tasks: BackgroundTasks, db: Session = Depends(get_db)):
    event = db.query(WebhookEvent).filter(WebhookEvent.id == event_id).first()
    if not event:
        raise HTTPException(status_code=404, detail="Event not found")
    
    event.attempts = 0
    event.status = DeliveryStatus.PENDING.value
    db.commit()

    background_tasks.add_task(dispatch_event_task, event.id)
    return {"event_id": event.id, "status": "REPLAY_TRIGGERED"}