import pika
import mysql.connector
import json
import os
import time
import sys
import signal
from datetime import datetime
from http.server import HTTPServer, BaseHTTPRequestHandler
import threading

# Environment Variables
RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "rabbitmq")
RABBITMQ_PORT = int(os.getenv("RABBITMQ_PORT", 5672))
RABBITMQ_USER = os.getenv("RABBITMQ_USER", "guest")
RABBITMQ_PASS = os.getenv("RABBITMQ_PASS", "guest")
QUEUE_NAME = "user_activity_events"

MYSQL_HOST = os.getenv("MYSQL_HOST", "mysql")
MYSQL_PORT = int(os.getenv("MYSQL_PORT", 3306))
MYSQL_USER = os.getenv("MYSQL_USER", "root")
MYSQL_PASSWORD = os.getenv("MYSQL_PASSWORD", "root_password")
MYSQL_DB = os.getenv("MYSQL_DB", "user_activity_db")

global_consumer = None

class HealthCheckHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == '/health':
            is_healthy = False
            try:
                if global_consumer and global_consumer.db_conn and global_consumer.db_conn.is_connected() and \
                   global_consumer.rmq_conn and global_consumer.rmq_conn.is_open:
                    is_healthy = True
            except Exception:
                pass
                
            if is_healthy:
                self.send_response(200)
                self.send_header('Content-type', 'application/json')
                self.end_headers()
                self.wfile.write(json.dumps({"status": "healthy", "service": "consumer-service"}).encode())
            else:
                self.send_response(503)
                self.send_header('Content-type', 'application/json')
                self.end_headers()
                self.wfile.write(json.dumps({"status": "unhealthy", "service": "consumer-service"}).encode())
        else:
            self.send_response(404)
            self.end_headers()

def run_health_server():
    server = HTTPServer(('0.0.0.0', 8001), HealthCheckHandler)
    print("Health check server starting on port 8001...")
    server.serve_forever()

class ActivityConsumer:
    def __init__(self):
        self.db_conn = None
        self.rmq_conn = None
        self.channel = None
        self._connect_db()
        self._connect_rmq()

    def _connect_db(self):
        retries = 10
        while retries > 0:
            try:
                self.db_conn = mysql.connector.connect(
                    host=MYSQL_HOST,
                    port=MYSQL_PORT,
                    user=MYSQL_USER,
                    password=MYSQL_PASSWORD,
                    database=MYSQL_DB
                )
                print("Successfully connected to MySQL")
                return
            except Exception as e:
                print(f"MySQL connection failed, retrying... ({retries} left). Error: {e}")
                retries -= 1
                time.sleep(5)
        print("Could not connect to MySQL. Exiting.")
        sys.exit(1)

    def _connect_rmq(self):
        retries = 10
        while retries > 0:
            try:
                credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASS)
                parameters = pika.ConnectionParameters(
                    host=RABBITMQ_HOST,
                    port=RABBITMQ_PORT,
                    credentials=credentials,
                    heartbeat=600
                )
                self.rmq_conn = pika.BlockingConnection(parameters)
                self.channel = self.rmq_conn.channel()
                self.channel.queue_declare(queue=QUEUE_NAME, durable=True)
                self.channel.basic_qos(prefetch_count=1)
                print("Successfully connected to RabbitMQ")
                return
            except Exception as e:
                print(f"RabbitMQ connection failed, retrying... ({retries} left). Error: {e}")
                retries -= 1
                time.sleep(5)
        print("Could not connect to RabbitMQ. Exiting.")
        sys.exit(1)

    def process_message(self, ch, method, properties, body):
        try:
            print(f"Received message: {body.decode()}")
            data = json.loads(body.decode())
            
            # Ensure DB connection is alive
            if not self.db_conn.is_connected():
                self._connect_db()

            cursor = self.db_conn.cursor()
            
            # SQL for insertion
            sql = """INSERT INTO user_activities 
                     (user_id, event_type, timestamp, metadata) 
                     VALUES (%s, %s, %s, %s)"""
            
            # Convert metadata to JSON string
            metadata_json = json.dumps(data.get('metadata', {}))
            
            # Parse timestamp if it's a string
            ts = data['timestamp']
            if isinstance(ts, str):
                try:
                    # Handle flexible timestamp formats if needed, here assuming ISO
                    ts = datetime.fromisoformat(ts.replace('Z', '+00:00'))
                except:
                    ts = datetime.now()

            val = (data['user_id'], data['event_type'], ts, metadata_json)
            
            cursor.execute(sql, val)
            self.db_conn.commit()
            cursor.close()
            
            print(f"Successfully processed and stored event for user {data['user_id']}")
            ch.basic_ack(delivery_tag=method.delivery_tag)
            
        except Exception as e:
            print(f"Error processing message: {e}")
            # Log error and acknowledge to prevent queue blockage as per core requirements
            # In a production system, we'd use a Dead Letter Queue (DLQ)
            ch.basic_ack(delivery_tag=method.delivery_tag)

    def start(self):
        self.channel.basic_consume(queue=QUEUE_NAME, on_message_callback=self.process_message)
        print("Starting consumption...")
        self.channel.start_consuming()

    def shutdown(self, sig, frame):
        print("Shutdown signal received. Cleaning up...")
        if self.db_conn:
            self.db_conn.close()
        if self.rmq_conn:
            self.rmq_conn.close()
        sys.exit(0)

if __name__ == "__main__":
    global_consumer = ActivityConsumer()

    # Start health check server in background
    health_thread = threading.Thread(target=run_health_server, daemon=True)
    health_thread.start()
    
    # Register shutdown signals
    signal.signal(signal.SIGTERM, global_consumer.shutdown)
    signal.signal(signal.SIGINT, global_consumer.shutdown)
    
    global_consumer.start()
