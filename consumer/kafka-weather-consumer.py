from confluent_kafka import Consumer
import json
import pymysql
from datetime import datetime
import os

conf = {
    'bootstrap.servers': os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:9093'),
    'group.id': 'weather-consumer-group',
    'auto.offset.reset': 'earliest'
}

KAFKA_TOPIC = os.getenv('KAFKA_TOPIC', 'simple-weather-topic')

print("Starting Kafka consumer...")
consumer = Consumer(conf)
consumer.subscribe([KAFKA_TOPIC])
print(f"Kafka consumer started and subscribed to topic '{KAFKA_TOPIC}'.")


db = None
cursor = None

try:
    db = pymysql.connect(
        host=os.getenv('MYSQL_HOST', 'mysql'),
        user=os.getenv('MYSQL_USER', 'kafka_user'),
        password=os.getenv('MYSQL_PASSWORD', 'kafka_password'),
        database=os.getenv('MYSQL_DATABASE', 'kafka_data'),
        port=int(os.getenv('MYSQL_PORT', 3306))
    )
    print("Connected to database successfully!")

    while True:
        msg = consumer.poll(1.0)        
        if msg is None: continue
            
        if msg.error(): print(f"Error: {msg.error()}")
        else:
            guid = msg.key()
            timestamp_ms = msg.timestamp()[1]
            timestamp = datetime.fromtimestamp(timestamp_ms / 1000.0)
            data = json.loads(msg.value().decode('utf-8'))
            
            try:
                cursor = db.cursor()
                cursor.execute("""
                    INSERT INTO Weather (GUID, name, country, lat, lon, local_time, temp_c, temp_f, is_day, condition_text, condition_icon, condition_code, kafka_timestamp)
                    VALUES              (%s,   %s,   %s,      %s,  %s,  %s,         %s,     %s,     %s,     %s,             %s,             %s,             %s)""", 
                    (guid, data['location']['name'], data['location']['country'], 
                     data['location']['lat'], data['location']['lon'], data['location']['localtime'], 
                     data['current']['temp_c'], data['current']['temp_f'], data['current']['is_day'], 
                     data['current']['condition']['text'], data['current']['condition']['icon'], 
                     data['current']['condition']['code'], timestamp)
                )
                db.commit()
                
                
            except Exception as e:
                print(f"Database error: {e}")
                db.rollback()
            finally:
                if cursor:
                    cursor.close()
        
except KeyboardInterrupt:
    print("\nShutting down consumer...")
except Exception as e:
    print(f"ERROR: {e}")
finally:
    if db:
        db.close()
        print("Database connection closed.")
    consumer.close()
    print("Consumer closed.")