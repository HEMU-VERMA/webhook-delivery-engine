import pytest
import hmac
import hashlib
from fastapi.testclient import TestClient
from app import app, Base, engine, sign_payload, dispatch_event_task

client = TestClient(app)

@pytest.fixture(autouse=True)
def setup_database():
    Base.metadata.drop_all(bind=engine)
    Base.metadata.create_all(bind=engine)
    yield

def test_signature_generation():
    secret = "test_secret_key"
    payload = '{"event": "payment.succeeded"}'
    ts = 1700000000
    
    header = sign_payload(payload, secret, ts)
    expected_hash = hmac.new(
        secret.encode(),
        f"t={ts},{payload}".encode(),
        hashlib.sha256
    ).hexdigest()
    assert header == f"t={ts},v1={expected_hash}"

def test_dead_letter_queue_routing_on_failure():
    payload = {
        "target_url": "http://127.0.0.1:9999/failed-destination",
        "secret_key": "sec_123",
        "event_type": "charge.refunded",
        "payload": {"refund_id": "ref_1"}
    }
    
    res = client.post("/events/emit", json=payload)
    assert res.status_code == 202
    event_id = res.json()["event_id"]

    dispatch_event_task(event_id)

    status_res = client.get(f"/events/{event_id}").json()
    assert status_res["status"] == "DEAD_LETTER"
    assert status_res["attempts"] == 3