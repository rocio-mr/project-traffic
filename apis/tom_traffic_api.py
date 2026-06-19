import requests
import os
from dotenv import load_dotenv

load_dotenv()

API_KEY = os.getenv("TOM_TOM_API_KEY")

def get_traffic_data(latitude: float, longitude: float):
    url = (
        "https://api.tomtom.com/traffic/services/4/"
        "flowSegmentData/absolute/10/json"
        f"?key={API_KEY}"
        f"&point={latitude},{longitude}"
    )

    response = requests.get(url, timeout=30)
    
    response.raise_for_status()
    
    data = response.json()

    
    flow = data.get("flowSegmentData", {})

    return {
        "latitude": latitude,
        "longitude": longitude,
        "current_speed": flow.get("currentSpeed"),
        "free_flow_speed": flow.get("freeFlowSpeed"),
        "congestion_ratio": (
            flow.get("currentSpeed", 0)
            / flow.get("freeFlowSpeed", 1)
        ),
        "current_travel_time": flow.get("currentTravelTime"),
        "free_flow_travel_time": flow.get("freeFlowTravelTime"),
        "confidence": flow.get("confidence"),
        "road_closure": flow.get("roadClosure")
    }
    
    
if __name__ == "__main__":
    
    result = get_traffic_data(
        40.7580,
    -73.9855
    )
    
    print(result)