import time
import uuid

import requests
from flask import Flask, Response, request
from prometheus_client import CONTENT_TYPE_LATEST

from bus import EVENT_TOPIC, open_lag_reader, open_producer, pack_event, read_metrics, send_to_kafka

app = Flask(__name__)
producer = open_producer()
lag_reader = open_lag_reader()


@app.post("/events")
def send_event():
    event = request.get_json()
    if not isinstance(event, dict):
        return {"error": "expected an event object"}, 400
    event.setdefault("event_id", str(uuid.uuid4()))
    event.setdefault("timestamp", time.time_ns() // 1000)
    default_version = 2 if event.get("event_type") == "PRODUCT_RECEIVED" else 1
    try:
        version = int(request.args.get("version", default_version))
        packet = pack_event(event, version)
        offset = send_to_kafka(producer, EVENT_TOPIC, event["event_id"], packet)
    except (ValueError, KeyError, TypeError, OverflowError) as error:
        return {"error": str(error)}, 400
    except (requests.RequestException, RuntimeError) as error:
        return {"error": str(error)}, 503
    return {"event_id": event["event_id"], "offset": offset}, 202


@app.get("/metrics")
def show_lag():
    return Response(read_metrics(lag_reader), content_type=CONTENT_TYPE_LATEST)


app.run(host="0.0.0.0", port=8080)
