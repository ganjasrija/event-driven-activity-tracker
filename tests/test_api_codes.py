import requests

API_URL = "http://localhost:8000/api/v1/events/track"

def test_validation_failure():
    # Missing user_id
    payload = {
        "event_type": "page_view",
        "timestamp": "2023-10-27T10:00:00Z",
        "metadata": {}
    }
    response = requests.post(API_URL, json=payload)
    print(f"Validation failure status: {response.status_code}")
    assert response.status_code == 400
    print("Success: Received 400 for invalid payload")

def test_success():
    payload = {
        "user_id": 123,
        "event_type": "page_view",
        "timestamp": "2023-10-27T10:00:00Z",
        "metadata": {"url": "/test"}
    }
    response = requests.post(API_URL, json=payload)
    print(f"Success status: {response.status_code}")
    assert response.status_code == 202
    print("Success: Received 202 for valid payload")

if __name__ == "__main__":
    test_validation_failure()
    test_success()
