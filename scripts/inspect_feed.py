import httpx
from google.transit import gtfs_realtime_pb2
from datetime import datetime



URL = "https://proxy.transport.data.gouv.fr/resource/sncf-gtfs-rt-trip-updates"

reponse = httpx.get(URL, timeout=30)
print("Code HTTP :", reponse.status_code)
print("Taille :", len(reponse.content), "octets")


feed = gtfs_realtime_pb2.FeedMessage()
feed.ParseFromString(reponse.content)

print("Nombre de trains :", len(feed.entity))
horodatage = feed.header.timestamp
print("Heure du flux :", datetime.fromtimestamp(horodatage))

print("\n--- Premier train ---")
print(feed.entity[0])
