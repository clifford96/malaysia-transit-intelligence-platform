import json
import os
import time

import requests
from dotenv import load_dotenv
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient
from google.transit import gtfs_realtime_pb2

load_dotenv()

BOOTSTRAP_SERVERS = os.getenv("REDPANDA_BOOTSTRAP_SERVERS")
USERNAME = os.getenv("REDPANDA_USERNAME")
PASSWORD = os.getenv("REDPANDA_PASSWORD")
TOPIC = os.getenv("KAFKA_TOPIC", "vehicle_positions")
GTFS_REALTIME_URL = os.getenv(
    "GTFS_REALTIME_URL",
    "https://api.data.gov.my/gtfs-realtime/vehicle-position/prasarana?category=rapid-bus-mrtfeeder",
)


def build_kafka_config(client_id):
    return {
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "security.protocol": "SASL_SSL",
        "sasl.mechanisms": "SCRAM-SHA-256",
        "sasl.username": USERNAME,
        "sasl.password": PASSWORD,
        "client.id": client_id,
    }


def validate_environment():
    required_env = {
        "REDPANDA_BOOTSTRAP_SERVERS": BOOTSTRAP_SERVERS,
        "REDPANDA_USERNAME": USERNAME,
        "REDPANDA_PASSWORD": PASSWORD,
        "KAFKA_TOPIC": TOPIC,
    }
    missing = [name for name, value in required_env.items() if not value]

    if missing:
        raise RuntimeError(
            f"Missing required environment variables: {', '.join(missing)}"
        )


def verify_topic_access():
    admin = AdminClient(build_kafka_config("malaysia-transit-metadata-check"))
    metadata = admin.list_topics(topic=TOPIC, timeout=10)
    topic_metadata = metadata.topics.get(TOPIC)

    if topic_metadata is None:
        raise RuntimeError(
            f"Topic '{TOPIC}' was not returned by the broker metadata request."
        )

    if topic_metadata.error is not None:
        raise RuntimeError(
            f"Topic '{TOPIC}' is not accessible with the configured Redpanda "
            f"credentials: {topic_metadata.error}"
        )


def make_delivery_report(status):
    def delivery_report(err, msg):
        if err is not None:
            status["failed"] += 1
            status["last_error"] = err
            print(f"Delivery failed topic={msg.topic()}: {err}")
        else:
            status["delivered"] += 1
            print(
                f"Delivered topic={msg.topic()} partition={msg.partition()} offset={msg.offset()}"
            )

    return delivery_report


def fetch_vehicle_positions():
    response = requests.get(GTFS_REALTIME_URL, timeout=30)
    response.raise_for_status()

    feed = gtfs_realtime_pb2.FeedMessage()
    feed.ParseFromString(response.content)

    records = []

    for entity in feed.entity:
        if not entity.HasField("vehicle"):
            continue

        vehicle = entity.vehicle
        position = vehicle.position

        record = {
            "entity_id": entity.id,
            "vehicle_id": vehicle.vehicle.id if vehicle.HasField("vehicle") else None,
            "trip_id": vehicle.trip.trip_id if vehicle.HasField("trip") else None,
            "route_id": vehicle.trip.route_id if vehicle.HasField("trip") else None,
            "latitude": position.latitude,
            "longitude": position.longitude,
            "bearing": position.bearing,
            "speed": position.speed,
            "event_timestamp": vehicle.timestamp,
            "ingestion_timestamp": int(time.time()),
            "source": "data.gov.my_gtfs_realtime",
        }

        records.append(record)

    return records


def main():
    validate_environment()
    verify_topic_access()
    producer = Producer(build_kafka_config("malaysia-transit-producer"))

    while True:
        try:
            records = fetch_vehicle_positions()
            status = {"delivered": 0, "failed": 0, "last_error": None}
            delivery_report = make_delivery_report(status)

            for record in records:
                key = record.get("vehicle_id") or record.get("entity_id")

                producer.produce(
                    topic=TOPIC,
                    key=str(key).encode("utf-8") if key else None,
                    value=json.dumps(record).encode("utf-8"),
                    callback=delivery_report,
                )
                producer.poll(0)

            producer.flush()

            if status["failed"]:
                raise RuntimeError(
                    f"Delivered {status['delivered']} of {len(records)} records to "
                    f"topic '{TOPIC}'. Last broker error: {status['last_error']}"
                )

            print(f"Delivered {status['delivered']} records to topic={TOPIC}")

        except Exception as e:
            print(f"Error: {e}")

        time.sleep(30)


if __name__ == "__main__":
    try:
        main()
    except Exception as e:
        print(f"Startup failed: {e}")
