import os
import requests
import time
import pandas as pd
import random
from pathlib import Path
from dotenv import load_dotenv
from google.transit import gtfs_realtime_pb2
import pyarrow.parquet as pq

load_dotenv()

BASE_DIR = Path(__file__).resolve().parent.parent
DATA_PATH = BASE_DIR / "data" / "yellow_tripdata_2026-04.parquet"

""" BUSES """

BUS_KEY = os.getenv("BUS_KEY")

BUS_URL = f"https://gtfsrt.prod.obanyc.com/vehiclePositions?key={BUS_KEY}"

def get_buses():
    r = requests.get(BUS_URL)
    feed = gtfs_realtime_pb2.FeedMessage()
    feed.ParseFromString(r.content)
    
    buses = []
    
    for entity in feed.entity:
        if entity.HasField("vehicle"):
            v = entity.vehicle
            
            buses.append({
                "type": "bus",
                "id": v.vehicle.id,
                "lat": v.position.latitude,
                "lon": v.position.longitude,
                "timestamp": v.timestamp
            })
            
    return buses

""" TAXIS """

def simulate_taxis(file_path=DATA_PATH, limit=100):
    
    parquet_file = pq.ParquetFile(file_path)
    
    for batch in parquet_file.iter_batches(batch_size=limit):
        df = batch.to_pandas()
        break
    # df = pd.read_parquet(file_path).head(limit)
        # print(df.columns)
    for row in df.itertuples(index=False):
    # for i, row in df.itertuples(index=False):
            
        # lat = row["pickup_latitude"]
        # lon = row["pickup_longitude"]
        
        lat = random.uniform(40.55, 40.90)
        lon = random.uniform(-74.15, -73.70)
            
        #Simulacion del movimiento
        lat += random.uniform(-0.002, 0.002)
        lon += random.uniform(-0.002, 0.002)
            
        yield {
            "type": "taxi",
            "id": getattr(row, "VendorID", "taxi"),
            "lat": lat,
            "lon": lon,
            "fare": getattr(row, "fare_amount", 0.0),
            "trip_distance": getattr(row, "trip_distance", 0.0),
            "timestamp": time.time()
        }
            

if __name__ == "__main__":

   
    print("🚌 Buses:", len(get_buses()))
    taxi_stream = simulate_taxis(limit=5)
    print("\n🚖 Simulando datos de Taxis (Streaming):")
    for taxi in taxi_stream:
        print(taxi)
#     taxi_stream = simulate_taxis()

#     for _ in range(5):
#         print(next(taxi_stream)) 
    