from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from datetime import datetime
import httpx
from dotenv import load_dotenv
import os
load_dotenv()
app = FastAPI(
    title="Cosmic Sentinel Real-Time Radar",
    description="Live FastAPI wrapper streaming parsed telemetry data from NASA's NeoWs API"
)

# Enable CORS so your Three.js/D3.js frontend can fetch this data from localhost
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

NASA_FEED_URL = "https://api.nasa.gov/neo/rest/v1/feed"
# NASA provides 'DEMO_KEY' for testing. Swap this out with your own key from api.nasa.gov if you hit rate limits.
# Fetch the key from the environment, falling back to DEMO_KEY if not found
NASA_API_KEY = os.getenv("NASA_API_KEY", "DEMO_KEY")


def calculate_risk_index(diameter_max: float, miss_distance_au: float, velocity_kmh: float) -> float:
    """
    Computes a normalized risk coefficient (0 to 100) based on real-time size,
    speed, and distance constraints of a near-earth asteroid.
    """
    if miss_distance_au == 0:
        return 100.0
    # Formula: Multiplies physical scale factors against velocity, inversed against proximity thresholds
    score = (diameter_max * velocity_kmh) / (miss_distance_au * 50000)
    return min(round(score, 2), 100.0)


@app.get("/api/radar/realtime")
async def get_realtime_space_data():
    # 1. Dynamically get today's date in YYYY-MM-DD format
    today_str = datetime.utcnow().strftime("%Y-%m-%d")

    # 2. Set up the outbound parameters for the official NASA database query
    params = {
        "start_date": today_str,
        "end_date": today_str,
        "api_key": NASA_API_KEY
    }

    # 3. Use an asynchronous client to stream the real-time payload from NASA
    async with httpx.AsyncClient() as client:
        try:
            response = await client.get(NASA_FEED_URL, params=params)
            response.raise_for_status()
            nasa_payload = response.json()
        except httpx.HTTPStatusError as exc:
            raise HTTPException(
                status_code=exc.response.status_code,
                detail=f"Error streaming data from NASA upstream services: {exc}"
            )
        except Exception as e:
            raise HTTPException(status_code=500, detail=f"Internal connection failure: {str(e)}")

    # 4. Ingest and parse the nested payload for easier UI consumption
    asteroids_today = nasa_payload.get("near_earth_objects", {}).get(today_str, [])
    processed_radar_list = []

    for neo in asteroids_today:
        # Extract sizes
        max_dia = float(neo["estimated_diameter"]["kilometers"]["estimated_diameter_max"])

        # Safely capture nested close approach telemetry maps
        approach_data = neo["close_approach_data"][0] if neo.get("close_approach_data") else {}
        miss_distance = float(approach_data.get("miss_distance", {}).get("astronomical", 0.0))
        velocity = float(approach_data.get("relative_velocity", {}).get("kilometers_per_hour", 0.0))

        # Calculate custom risk metrics
        risk_score = calculate_risk_index(max_dia, miss_distance, velocity)

        # Build clean JSON packet for the Three.js vector mapping loops
        processed_radar_list.append({
            "id": neo.get("id"),
            "name": neo.get("name"),
            "is_potentially_hazardous": neo.get("is_potentially_hazardous_asteroid", False),
            "risk_analysis_score": risk_score,
            "metrics": {
                "estimated_max_diameter_km": max_dia,
                "miss_distance_au": miss_distance,
                "velocity_kmh": velocity
            }
        })

    return {
        "tracking_date": today_str,
        "total_objects_detected": len(processed_radar_list),
        "asteroids": processed_radar_list
    }