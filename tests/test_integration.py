import requests
import time
import os
import mysql.connector

# Settings
API_URL = "http://localhost:8000/api/v1/events/track"
MYSQL_HOST = os.getenv("MYSQL_HOST", "mysql")
MYSQL_USER = os.getenv("MYSQL_USER", "root")
MYSQL_PASSWORD = os.getenv("MYSQL_PASSWORD", "root_password")
MYSQL_DB = os.getenv("MYSQL_DB", "user_activity_db")

def test_end_to_end_activity_tracking():
    # 1. Send an event
    payload = {
        "user_id": 999,
        "event_type": "test_event",
        "timestamp": "2023-11-01T12:00:00Z",
        "metadata": {"test_key": "test_value"}
    }
    
    response = requests.post(API_URL, json=payload)
    assert response.status_code == 202
    print("\n[STEP 1] Event sent successfully")

    # 2. Wait for consumer to process
    time.sleep(5)
    print("[STEP 2] Waited 5s for processing")

    # 3. Check Database
    conn = mysql.connector.connect(
        host=MYSQL_HOST,
        user=MYSQL_USER,
        password=MYSQL_PASSWORD,
        database=MYSQL_DB
    )
    cursor = conn.cursor(dictionary=True)
    
    cursor.execute("SELECT * FROM user_activities WHERE user_id = 999 ORDER BY id DESC LIMIT 1")
    record = cursor.fetchone()
    
    assert record is not None
    assert record['event_type'] == "test_event"
    print(f"[STEP 3] Verified database record: {record}")
    
    cursor.close()
    conn.close()

if __name__ == "__main__":
    test_end_to_end_activity_tracking()
