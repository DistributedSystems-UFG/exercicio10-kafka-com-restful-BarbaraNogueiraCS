"""REST service and Kafka consumer for processed sensor readings.

This module replaces the gRPC service from Exercise 09 with a RESTful API.
It still keeps Kafka as the asynchronous Pub-Sub mechanism and SQLite as the
local persistence layer.

Responsibilities:
1. Consume processed sensor events from the Kafka topic configured in config.PROCESSED_TOPIC.
2. Store valid processed events in SQLite through database.py.
3. Expose REST endpoints so clients can query the stored data using HTTP/JSON.
"""

from __future__ import annotations

from contextlib import asynccontextmanager
import json
import logging
import threading
from typing import Any, Dict, List, Optional

from fastapi import FastAPI, HTTPException, Query
from kafka import KafkaConsumer
from kafka.errors import KafkaError, NoBrokersAvailable
import uvicorn

import config
import database

logger = logging.getLogger(__name__)
_stop_event = threading.Event()
_kafka_thread: Optional[threading.Thread] = None


def normalize_reading(row: Dict[str, Any]) -> Dict[str, Any]:
    """Convert a SQLite row dictionary into a JSON-friendly reading dictionary."""
    return {
        "id": int(row["id"]),
        "sensor_id": str(row["sensor_id"]),
        "timestamp": str(row["timestamp"]),
        "temperature": float(row["temperature"]),
        "average_temperature": float(row["average_temperature"]),
        "minimum_temperature": float(row["minimum_temperature"]),
        "maximum_temperature": float(row["maximum_temperature"]),
        "status": str(row["status"]),
    }


def consume_processed_events() -> None:
    """Consume processed Kafka events and persist them in SQLite.

    The function runs in a background thread started with the REST application.
    If Kafka is not available yet, it waits a few seconds and retries, so the
    REST API can start without immediately crashing.
    """
    logger.info("Kafka database writer thread started.")

    while not _stop_event.is_set():
        consumer: Optional[KafkaConsumer] = None
        try:
            consumer = KafkaConsumer(
                config.PROCESSED_TOPIC,
                bootstrap_servers=config.KAFKA_BOOTSTRAP_SERVERS,
                group_id=config.CONSUMER_GROUP_SERVICE,
                auto_offset_reset="earliest",
                enable_auto_commit=True,
                consumer_timeout_ms=1000,
                value_deserializer=lambda value: value.decode("utf-8"),
            )

            logger.info("Consuming processed events from Kafka topic '%s'.", config.PROCESSED_TOPIC)

            while not _stop_event.is_set():
                for message in consumer:
                    if _stop_event.is_set():
                        break

                    raw_payload = message.value
                    try:
                        event = json.loads(raw_payload)
                        new_id = database.insert_processed_reading(event, raw_payload)
                        logger.info("Stored processed reading id=%s sensor=%s.", new_id, event.get("sensor_id"))
                    except (json.JSONDecodeError, KeyError, TypeError, ValueError) as error:
                        logger.warning("Invalid processed event ignored: %s. Error: %s", raw_payload, error)

        except NoBrokersAvailable:
            logger.warning(
                "Kafka broker unavailable at %s. Retrying in 5 seconds.",
                config.KAFKA_BOOTSTRAP_SERVERS,
            )
            _stop_event.wait(5)
        except KafkaError as error:
            logger.exception("Kafka error while consuming processed events: %s", error)
            _stop_event.wait(5)
        except Exception as error:  # Defensive guard for an academic demo service.
            logger.exception("Unexpected error in Kafka consumer thread: %s", error)
            _stop_event.wait(5)
        finally:
            if consumer is not None:
                consumer.close()

    logger.info("Kafka database writer thread stopped.")


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Start and stop infrastructure used by the REST API."""
    global _kafka_thread

    database.init_db()
    _stop_event.clear()
    _kafka_thread = threading.Thread(target=consume_processed_events, daemon=True)
    _kafka_thread.start()

    logger.info("SQLite database path: %s", config.DB_PATH)
    yield

    _stop_event.set()
    if _kafka_thread is not None:
        _kafka_thread.join(timeout=5)


app = FastAPI(
    title="Sensor Monitoring REST API",
    description=(
        "RESTful API for querying sensor readings produced and processed through Kafka. "
        "This service replaces the gRPC layer from Exercise 09."
    ),
    version="1.0.0",
    lifespan=lifespan,
)


@app.get("/health", tags=["health"])
def health_check() -> Dict[str, str]:
    """Return a simple status response used to verify that the API is running."""
    return {"status": "ok"}


@app.get("/sensors", tags=["sensors"])
def list_sensors() -> Dict[str, List[str]]:
    """Return all sensor ids that have at least one stored reading."""
    return {"sensor_ids": database.list_sensors()}


@app.get("/sensors/{sensor_id}/latest", tags=["sensors"])
def get_latest_reading(sensor_id: str) -> Dict[str, Any]:
    """Return the most recent stored reading of a specific sensor."""
    row = database.get_latest_reading(sensor_id)
    if row is None:
        raise HTTPException(status_code=404, detail=f"No reading found for sensor '{sensor_id}'.")
    return normalize_reading(row)


@app.get("/sensors/{sensor_id}/history", tags=["sensors"])
def get_sensor_history(
    sensor_id: str,
    limit: int = Query(default=10, ge=1, le=100, description="Maximum number of readings to return."),
) -> Dict[str, List[Dict[str, Any]]]:
    """Return recent readings of a specific sensor, ordered from newest to oldest."""
    rows = database.get_history(sensor_id, limit)
    return {"readings": [normalize_reading(row) for row in rows]}


@app.get("/sensors/{sensor_id}/summary", tags=["sensors"])
def get_sensor_summary(sensor_id: str) -> Dict[str, Any]:
    """Return aggregated historical information of a specific sensor."""
    summary = database.get_summary(sensor_id)
    if summary is None:
        raise HTTPException(status_code=404, detail=f"No summary found for sensor '{sensor_id}'.")
    return summary


@app.get("/readings/count", tags=["readings"])
def count_readings() -> Dict[str, int]:
    """Return how many processed readings are stored in SQLite."""
    return {"count": database.count_readings()}


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
    )
    uvicorn.run("sensor_service_rest:app", host=config.REST_HOST, port=config.REST_PORT, reload=False)
