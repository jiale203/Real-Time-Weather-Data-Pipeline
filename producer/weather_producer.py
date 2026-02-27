import json
import requests 
import time
import boto3
from datetime import datetime, timezone
import os

API_KEY = os.getenv("API_KEY")
CITY = ["Valencia"]
BUCKET = "weather-bronze"

'''def remove_0_prec(s):
    prec = []
    for i in range(len(s['minutely'])):
        if s['minutely'][i]['precipitation'] != 0:
            prec.append(s['minutely'][i])
    return prec'''

def get_coordinate(city_url):
    coordinate_data = requests.get(city_url).json()
    lat = coordinate_data[0]['lat']
    lon = coordinate_data[0]['lon']
    return lat, lon

s3 = boto3.client(
    "s3",
    endpoint_url = os.getenv("MINIO_ENDPOINT"),
    aws_access_key_id = os.getenv("AWS_ACCESS_KEY_ID"),
    aws_secret_access_key = os.getenv("AWS_SECRET_ACCESS_KEY")
)
while True:
    for city in CITY:
        city_url = f"http://api.openweathermap.org/geo/1.0/direct?q={city}&limit=1&appid={API_KEY}"
        lat, lon = get_coordinate(city_url)
        
        url = f"https://api.openweathermap.org/data/3.0/onecall?lat={lat}&lon={lon}&appid={API_KEY}"
        weather_data = requests.get(url).json()

        #weather_data['minutely'] = remove_0_prec(weather_data)
        
        timestamp = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M")
        filename = f"{city}/{timestamp}.json"
        
        s3.put_object(Bucket=BUCKET, Key=filename, Body=json.dumps(weather_data))
        print("Saved:", filename)
        time.sleep(60)
