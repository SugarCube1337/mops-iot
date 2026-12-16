"""Create the data view after Kibana has finished initial migrations."""
import time

import httpx

view = {"id": "iot-logs", "name": "IoT", "title": "iot-logs-*", "timeFieldName": "@timestamp"}
with httpx.Client(base_url="http://kibana:5601/api/", headers={"kbn-xsrf": "iot"}) as client:
    for _ in range(120):
        try:
            if client.get("data_views/data_view/iot-logs").status_code != 200:
                client.post("data_views/data_view", json={"data_view": view}).raise_for_status()
            client.post("data_views/default", json={"data_view_id": view["id"], "force": True}).raise_for_status()
            print("Kibana data view ready:", view["title"])
            break
        except httpx.HTTPError as error:
            print("Waiting for Kibana:", error)
            time.sleep(3)
    else:
        raise SystemExit("Kibana setup timeout")
