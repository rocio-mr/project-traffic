import sys
from datetime import datetime
sys.path.append("/opt/airflow")

from airflow.decorators import dag, task
from apis.gtfs_api import get_buses, simulate_taxis
from apis.tom_traffic_api import get_traffic_data
from apis.database import get_conn

@dag(
    dag_id="mobility_pipeline",
    start_date=datetime(2026,1,1),
    schedule="*/5 * * * *",
    catchup=False,
    tags=["mobility"]
)

def mobility_pipeline():
    
    @task
    def taxis_task():
        return list(simulate_taxis(limit=100))
    
    @task
    def buses_task():
        return get_buses()
    
    
    @task
    def traffic_task():
        return get_traffic_data(40.7128, -74.0060)
        
    @task
    def transform_data(buses, taxis, traffic_response):
        vehicles = []
        #
        if isinstance(traffic_response, dict):
            if "segments" in traffic_response:
                traffic_list = traffic_response["segments"]
            else:
                traffic_list = [traffic_response]
        else:
            traffic_list = traffic_response if traffic_response is not None else []

        # buses
        for bus in buses:
            vehicles.append({
                "vehicle_id": bus["id"],
                "vehicle_type": "bus",
                "lat": bus["lat"],
                "lon": bus["lon"],
                "timestamp": bus["timestamp"]
            })

        # taxis
        for taxi in taxis:
            vehicles.append({
                "vehicle_id": taxi["id"],
                "vehicle_type": "taxi",
                "lat": taxi["lat"],
                "lon": taxi["lon"],
                "timestamp": taxi["timestamp"]
            })

        # JOIN con tráfico
        joined_data = []

        for vehicle in vehicles:

            closest_traffic = None
            min_distance = float("inf")

            for t in traffic_list:

                if not isinstance(t, dict):
                    continue

                distance = abs(vehicle["lat"] - t.get("latitude", 0)) + \
                           abs(vehicle["lon"] - t.get("longitude", 0))

                if distance < min_distance:
                    min_distance = distance
                    closest_traffic = t

            # defaults seguros
            travel_time = 1
            free_flow_time = 1
            if closest_traffic:
                travel_time = closest_traffic.get("current_travel_time") or closest_traffic.get("travel_time") or 1
                free_flow_time = closest_traffic.get("free_flow_travel_time") or closest_traffic.get("free_flow_time") or 1

            base_congestion = travel_time / free_flow_time if free_flow_time > 0 else 1.0
            
            # Simulación espacial de variación de tráfico en Manhattan
            # Centro de Manhattan (Times Square): 40.7580, -73.9855
            import random
            dist_to_center = abs(vehicle["lat"] - 40.7580) + abs(vehicle["lon"] - (-73.9855))
            
            # Factor de congestión: 1.0 en el centro, disminuye con la distancia
            center_factor = max(0.0, 1.0 - (dist_to_center * 12.0))
            
            # Congestión local: base + variación espacial + ruido aleatorio (-0.12 a 0.12)
            local_congestion = base_congestion + (center_factor * 0.75) + random.uniform(-0.12, 0.12)
            local_congestion = max(0.5, round(local_congestion, 2))
            
            # Velocidad ajustada por la congestión local
            base_free_speed = closest_traffic.get("free_flow_speed", 25) if closest_traffic else 25
            local_free_speed = base_free_speed if base_free_speed > 0 else 25
            
            local_speed = local_free_speed / local_congestion
            # Agregar ruido a la velocidad
            local_speed = max(2.0, round(local_speed + random.uniform(-2, 2), 1))

            joined_data.append({
                "vehicle_id": vehicle["vehicle_id"],
                "vehicle_type": vehicle["vehicle_type"],
                "lat": vehicle["lat"],
                "lon": vehicle["lon"],
                "current_speed": local_speed,
                "free_flow_speed": local_free_speed,
                "travel_time": round(free_flow_time * local_congestion),
                "free_flow_time": free_flow_time,
                "congestion_ratio": local_congestion,
                "timestamp": vehicle["timestamp"]
            })

        return joined_data
    
    @task 
    def load_vehicles_to_postgres(joined_data):
        conn = get_conn()
        cur = conn.cursor()
        
        for d in joined_data:
            cur.execute(
                """
                INSERT INTO fact_vehicle_traffic (
                vehicle_id,
                vehicle_type,
                lat,
                lon,
                current_speed,
                free_flow_speed,
                travel_time,
                free_flow_time,
                congestion_ratio,
                inserted_at
                )
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,NOW())
                """, (
                d["vehicle_id"],
                d["vehicle_type"],
                d["lat"],
                d["lon"],
                d["current_speed"],
                d["free_flow_speed"],
                d["travel_time"],
                d["free_flow_time"],
                d["congestion_ratio"]
                    
                ))
        conn.commit()
        cur.close()
        conn.close()
            
        return len(joined_data)
    
    @task
    def calculate_metrics(joined_data):
        
        if not joined_data:
            return {
                "avg_speed": 0,
                "avg_congestion": 0,
                "total_records": 0
            }
            
        avg_speed = sum(d["current_speed"] for d in joined_data) / len(joined_data)
        
        avg_congestion = sum(d["congestion_ratio"] for d in joined_data) / len(joined_data)
        
        high_congestion_zones = len([
            d for d in joined_data
            if d["congestion_ratio"] > 1.2
        ])
        
        return {
            "avg_speed": avg_speed,
            "avg_congestion": avg_congestion,
            "high_congestion_zones": high_congestion_zones,
            "total_records": len(joined_data),
            "timestamp": datetime.utcnow().isoformat()
        }
        
        
    @task 
    def load_metrics_to_postgres(metrics):
        conn = get_conn()
        cur = conn.cursor()
        
        cur.execute("""
            INSERT INTO metrics_history (
            avg_speed,
            avg_congestion,
            high_congestion_zones,
            total_records,
            calculated_at
            )
            VALUES (%s,%s,%s,%s,NOW())       
            
        """, (
        metrics["avg_speed"],
        metrics["avg_congestion"],
        metrics["high_congestion_zones"],
        metrics["total_records"]
        ))
        
        conn.commit()
        cur.close()
        conn.close()
        
        return "metrics saved"
    
    
    b = buses_task()
    t = taxis_task()
    tr = traffic_task()
    
    joined = transform_data(b,t,tr)
    
    metrics = calculate_metrics(joined)
    
    load_vehicles_to_postgres(joined)
    load_metrics_to_postgres(metrics)
    
dag = mobility_pipeline()
    
    
    