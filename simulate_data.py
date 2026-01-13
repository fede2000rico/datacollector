import time
import json
import random
import logging
import paho.mqtt.client as mqtt

logging.basicConfig(level=logging.INFO)

BROKER = "localhost"
PORT = 1883

def main():
    client = mqtt.Client()
    try:
        client.connect(BROKER, PORT, 60)
        client.loop_start()
        print(f"🚀 [SIMULATOR] Connected to MQTT {BROKER}:{PORT}")
    except Exception as e:
        print(f"Connection failed: {e}")
        return

    job_ids = ["JOB_101", "JOB_102", "JOB_999"]
    
    try:
        while True:
            # 1. Throughput Data
            tp = round(random.uniform(100.0, 200.0), 2)
            payload_tp = {
                "machine_id": "machine_1",
                "value": tp,
                "timestamp": time.time(),
                "job_id": random.choice(job_ids)
            }
            
            client.publish("data_throughput", json.dumps(payload_tp))
            print(f"📤 [MQTT] Published to data_throughput: {tp}")

            # 2. Temperature Data
            temp = round(random.uniform(20.0, 80.0), 1)
            payload_temp = {
                "machine_id": "machine_1",
                "value": temp,
                "timestamp": time.time()
            }
            client.publish("data_temp", json.dumps(payload_temp))
            
            time.sleep(1)
            
    except KeyboardInterrupt:
        pass
    finally:
        client.loop_stop()
        client.disconnect()

if __name__ == "__main__":
    main()
