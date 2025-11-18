"""
Video playback control and state management
"""
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from typing import Optional, List
import httpx
import json
from kafka import KafkaProducer
import os
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = FastAPI(title="Playback Service", version="1.0.0")

# Kafka setup
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)



# Service URLs
CONTENT_CATALOG_SERVICE_URL = os.getenv("CONTENT_CATALOG_SERVICE_URL", "http://localhost:9005")
SESSION_MANAGEMENT_SERVICE_URL = os.getenv("SESSION_MANAGEMENT_SERVICE_URL", "http://localhost:9024")

# In-memory data store (for demo purposes)
data_db = {}


@app.get("/")
def health_check():
    return {"service": "applens-netflix-playback-service", "status": "healthy", "port": 9008}


@app.get("/health")
def detailed_health():
    return {
        "service": "applens-netflix-playback-service",
        "status": "healthy",
        "port": 9008,
        "version": "1.0.0"
    }



@app.post("/events/sample")
def send_sample_event():
    """Send a sample event to Kafka"""
    event_type = "playback.started"
    producer.send("playback-events", {
        "event_type": event_type,
        "service": "applens-netflix-playback-service",
        "timestamp": "2025-01-12T10:00:00Z"
    })
    logger.info(f"Published {event_type} to playback-events")
    return {"status": "sent", "event_type": event_type, "topic": "playback-events"}



@app.get("/api/content/{content_id}")
def call_content(content_id: str = "default"):
    """Call applens-netflix-content-catalog-service service"""
    try:
        with httpx.Client() as client:
            response = client.get(f"{CONTENT_CATALOG_SERVICE_URL}/content/{content_id}")
            response.raise_for_status()
            return response.json()
    except httpx.RequestError as e:
        logger.error(f"Error calling applens-netflix-content-catalog-service: {e}")
        raise HTTPException(status_code=503, detail="applens-netflix-content-catalog-service unavailable")


@app.get("/api/sessions/{session_id}")
def call_sessions(session_id: str = "default"):
    """Call applens-netflix-session-management-service service"""
    try:
        with httpx.Client() as client:
            response = client.get(f"{SESSION_MANAGEMENT_SERVICE_URL}/sessions/{session_id}")
            response.raise_for_status()
            return response.json()
    except httpx.RequestError as e:
        logger.error(f"Error calling applens-netflix-session-management-service: {e}")
        raise HTTPException(status_code=503, detail="applens-netflix-session-management-service unavailable")


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=9008)
