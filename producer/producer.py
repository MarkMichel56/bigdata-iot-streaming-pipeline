
import json
import socket
from queue import Queue
from threading import Thread

import paho.mqtt.client as mqtt


# MQTT Configuration
BROKER = "live-data.haltian.com"
PORT = 1883
TOPIC = "cloudext/json/pr/fi/office/#"

# Flume Configuration
FLUME_HOST = "flume"
FLUME_PORT = 44444

# Message Queue
messages = Queue()


# MQTT Callbacks
def on_connect(client, userdata, flags, reason_code, properties):
    print("Connected:", reason_code, flush=True)

    if reason_code == 0:
        result, mid = client.subscribe(TOPIC)
        print("Subscribed:", result, "Message ID:", mid, flush=True)


def on_message(client, userdata, msg):
    messages.put((msg.topic, msg.payload))


def on_disconnect(client, userdata, disconnect_flags, reason_code, properties):
    print("Disconnected:", reason_code, flush=True)


# Queue Worker
def process_messages():

    while True:
        topic, payload = messages.get()

        try:
            data = json.loads(payload.decode("utf-8"))

            # Prepare event for Flume
            event = {
                "topic": topic,
                "data": data
            }

            event_json = json.dumps(event, separators=(",", ":"))

            # Send event to Flume
            with socket.create_connection(
                (FLUME_HOST, FLUME_PORT),
                timeout=5
            ) as connection:

                connection.sendall(
                    (event_json + "\n").encode("utf-8")
                )

            print("\n" + "=" * 60, flush=True)
            print("EVENT SENT TO FLUME", flush=True)
            print("Topic:", topic, flush=True)
            print(json.dumps(data, indent=4), flush=True)
            print("=" * 60, flush=True)

        except (json.JSONDecodeError, UnicodeDecodeError) as error:
            print("Invalid JSON:", error, flush=True)

        except OSError as error:
            print("Flume connection error:", error, flush=True)

        finally:
            messages.task_done()


# Start Queue Worker
worker = Thread(
    target=process_messages,
    daemon=True
)

worker.start()


# MQTT Client
client = mqtt.Client(
    callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
    client_id="haltian-python-queue",
    protocol=mqtt.MQTTv31
)

client.on_connect = on_connect
client.on_message = on_message
client.on_disconnect = on_disconnect


# Start MQTT
try:
    client.connect(BROKER, PORT, 60)
    client.loop_forever()

except KeyboardInterrupt:
    print("\nStopping ingestion...", flush=True)
    client.disconnect()
