import requests
import json
from kafka import KafkaProducer
import uuid
import time
from faker import Faker
import os
import random
# API_KEY = '553e915a3be14033b9c224832260802'
# LOCATION = 'MESTIA'


BOOTSTRAP_SERVER = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:9093')
TOPIC_NAME = os.getenv('KAFKA_TOPIC', 'simple-weather-topic')
# URL = f'https://api.weatherapi.com/v1/current.json?key={API_KEY}&q={LOCATION}&aqi=no'

print("Starting Kafka producer...")
producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVER,
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)
print("Connected to Kafka successfully!")

while True:
    guid = uuid.uuid4().hex.encode('utf-8')
    print(guid, sep=' - ')
    try:
        # message = requests.get(URL).json()
        _faker = Faker()
        celsius = round(random.uniform(-10, 40), 2)
        message = {
            'location': {
                'name': _faker.city(),
                'country': _faker.country(),
                'lat': float(_faker.latitude()),
                'lon': float(_faker.longitude()),
                'localtime': _faker.date_time().isoformat()
            },
            'current': {
                'temp_c': celsius,
                'temp_f': celsius*1.8 + 32,
                'is_day': _faker.boolean(),
                'condition': {
                    'text': _faker.word(),
                    'icon': _faker.image_url(),
                    'code': _faker.random_number(digits=3)
                }
            }
        }
        print(message)
        
        producer.send(TOPIC_NAME, value=message, key=guid)
        producer.flush()
        
    except Exception as e:
        print(f"Error processing data: {e}")            
    
    
    # time.sleep(5)
    
