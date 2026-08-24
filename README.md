# Fault-Tolerant Webhook Delivery & Replay Engine

An asynchronous transactional outbox dispatcher built with **FastAPI**, **HTTPX**, and **HMAC-SHA256** payload signing.

## Architecture

* **Outbox Pattern:** Decouples event emission from client request execution.
* **Cryptographic Signatures:** Issues `Stripe-Signature` headers with timestamps to protect against payload tampering and replay attacks.
* **Exponential Backoff:** Progressively delays retries during transient network failures.
* **Dead-Letter Queue (DLQ):** Safely transitions permanently failing endpoints to `DEAD_LETTER` for inspection.
* **Self-Service Replay:** Exposes endpoints to re-dispatch events after consumer incidents are resolved.

## Setup & Running

```bash
python -m venv venv
source venv/bin/activate
pip install -r requirements.txt
uvicorn app:app --reload --port 8000