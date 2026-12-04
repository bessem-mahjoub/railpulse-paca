import json
from datetime import datetime, timezone

import httpx
from confluent_kafka import Producer
from google.protobuf.json_format import MessageToDict
from google.transit import gtfs_realtime_pb2

URL = "https://proxy.transport.data.gouv.fr/resource/sncf-gtfs-rt-trip-updates"
TOPIC = "rail.gtfsrt.trip_updates.v1"


producer = Producer({"bootstrap.servers": "localhost:19092"})

reponse = httpx.get(URL, timeout=30)
feed = gtfs_realtime_pb2.FeedMessage()
feed.ParseFromString(reponse.content)


recu_a = datetime.now(timezone.utc).isoformat()

nb_envoyes = 0


for entite in feed.entity:
    if not entite.HasField("trip_update"):
        continue

    trip = entite.trip_update.trip

    cle = f"{trip.trip_id}|{trip.start_date}"

    message = {
        "recu_a": recu_a,
        "flux_genere_a": feed.header.timestamp,
        "trip_id": trip.trip_id,
        "start_date": trip.start_date,
        "payload": MessageToDict(entite),
    }

    producer.produce(
        TOPIC,
        key=cle.encode(),
        value=json.dumps(message).encode(),
    )
    nb_envoyes += 1

producer.flush()

print(f"{nb_envoyes} trains envoyés dans {TOPIC}")