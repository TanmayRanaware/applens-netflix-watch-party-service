"""
Synchronized group watching
"""
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from typing import Optional, List
import httpx
import json
from kafka import KafkaProducer, KafkaConsumer
import os
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = FastAPI(title="Watch Party Service", version="1.0.0")

# Kafka setup
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)



# Service URLs
PLAYBACK_SERVICE_URL = os.getenv("PLAYBACK_SERVICE_URL", "http://localhost:9008")
SESSION_MANAGEMENT_SERVICE_URL = os.getenv("SESSION_MANAGEMENT_SERVICE_URL", "http://localhost:9024")

# In-memory data store (for demo purposes)
data_db = {}


@app.get("/")
def health_check():
    return {"service": "applens-netflix-watch-party-service", "status": "healthy", "port": 9037}


@app.get("/health")
def detailed_health():
    return {
        "service": "applens-netflix-watch-party-service",
        "status": "healthy",
        "port": 9037,
        "version": "1.0.0"
    }



from threading import Thread

def consume_events():
    """Consume events from Kafka"""
    consumer = KafkaConsumer(
        *['session-events'],
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_deserializer=lambda m: json.loads(m.decode('utf-8')),
        auto_offset_reset='earliest',
        group_id='applens-netflix-watch-party-service'
    )
    
    logger.info(f"Listening for events on topics: {', '.join(['session-events'])}")
    for message in consumer:
        event = message.value
        event_type = event.get("event_type")
        topic = message.topic
        logger.info(f"Received event: {event_type} from topic: {topic}")
        # Process event here

@app.on_event("startup")
def startup_event():
    """Start Kafka consumer on startup"""
    Thread(target=consume_events, daemon=True).start()
    logger.info("applens-netflix-watch-party-service started. Consumer initialized.")



@app.post("/api/sync")
def call_sync():
    """Call applens-netflix-playback-service service"""
    try:
        with httpx.Client() as client:
            response = client.post(f"{PLAYBACK_SERVICE_URL}/playback/sync", json={})
            response.raise_for_status()
            return response.json()
    except httpx.RequestError as e:
        logger.error(f"Error calling applens-netflix-playback-service: {e}")
        raise HTTPException(status_code=503, detail="applens-netflix-playback-service unavailable")


@app.get("/api/party/{party_id}")
def call_party(party_id: str = "default"):
    """Call applens-netflix-session-management-service service"""
    try:
        with httpx.Client() as client:
            response = client.get(f"{SESSION_MANAGEMENT_SERVICE_URL}/sessions/party/{party_id}")
            response.raise_for_status()
            return response.json()
    except httpx.RequestError as e:
        logger.error(f"Error calling applens-netflix-session-management-service: {e}")
        raise HTTPException(status_code=503, detail="applens-netflix-session-management-service unavailable")


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=9037)
