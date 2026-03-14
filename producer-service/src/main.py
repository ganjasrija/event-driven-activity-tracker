from fastapi import FastAPI, HTTPException, status, Body, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field
from datetime import datetime
import pika
import json
import os
import time
import threading
import signal
import sys
from typing import Any, Dict

app = FastAPI(title="Event Producer API")

@app.exception_handler(RequestValidationError)
async def validation_exception_handler(request: Request, exc: RequestValidationError):
    return JSONResponse(
        status_code=status.HTTP_400_BAD_REQUEST,
        content={"detail": exc.errors(), "message": "Invalid event payload"},
    )

# Environment Variables
RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "localhost")
RABBITMQ_PORT = int(os.getenv("RABBITMQ_PORT", 5672))
RABBITMQ_USER = os.getenv("RABBITMQ_USER", "guest")
RABBITMQ_PASS = os.getenv("RABBITMQ_PASS", "guest")
QUEUE_NAME = "user_activity_events"

class UserActivityEvent(BaseModel):
    user_id: int
    event_type: str
    timestamp: datetime
    metadata: Dict[str, Any] = Field(default_factory=dict)

# RabbitMQ Connection Management
class RabbitMQProducer:
    def __init__(self):
        self.connection = None
        self.channel = None
        self._connect()

    def _connect(self):
        retries = 5
        while retries > 0:
            try:
                credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASS)
                parameters = pika.ConnectionParameters(
                    host=RABBITMQ_HOST,
                    port=RABBITMQ_PORT,
                    credentials=credentials,
                    heartbeat=600,
                    blocked_connection_timeout=300
                )
                self.connection = pika.BlockingConnection(parameters)
                self.channel = self.connection.channel()
                self.channel.queue_declare(queue=QUEUE_NAME, durable=True)
                print("Successfully connected to RabbitMQ")
                return
            except pika.exceptions.AMQPConnectionError as e:
                print(f"RabbitMQ connection failed, retrying... ({retries} left). Error: {e}")
                retries -= 1
                time.sleep(5)
        
        print("Could not connect to RabbitMQ. Exiting.")
        sys.exit(1)

    def publish(self, event_data: dict):
        if not self.connection or self.connection.is_closed:
            self._connect()
        
        try:
            self.channel.basic_publish(
                exchange='',
                routing_key=QUEUE_NAME,
                body=json.dumps(event_data, default=str),
                properties=pika.BasicProperties(
                    delivery_mode=2,  # make message persistent
                )
            )
        except Exception as e:
            print(f"Failed to publish message: {e}")
            # Reconnect and try once more
            self._connect()
            self.channel.basic_publish(
                exchange='',
                routing_key=QUEUE_NAME,
                body=json.dumps(event_data, default=str),
                properties=pika.BasicProperties(
                    delivery_mode=2,
                )
            )

    def close(self):
        if self.connection and not self.connection.is_closed:
            self.connection.close()

producer = None

@app.on_event("startup")
async def startup_event():
    global producer
    producer = RabbitMQProducer()

@app.on_event("shutdown")
async def shutdown_event():
    if producer:
        producer.close()

@app.get("/health")
async def health_check():
    # Check RabbitMQ connection
    if producer and producer.connection and producer.connection.is_open:
        return {"status": "healthy", "service": "producer-service", "rabbitmq": "connected"}
    return HTTPException(
        status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
        detail={"status": "unhealthy", "rabbitmq": "disconnected"}
    )

@app.post("/api/v1/events/track", status_code=status.HTTP_202_ACCEPTED)
async def track_event(event: UserActivityEvent):
    try:
        event_dict = event.dict()
        producer.publish(event_dict)
        return {"message": "Event accepted and queued"}
    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to process event: {str(e)}"
        )

