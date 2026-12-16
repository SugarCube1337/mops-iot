"""End-to-end check against a running stack. Stop the simulator first."""
import time
from uuid import uuid4

import httpx

from iot.shared import API, mongo


def main():
    db = mongo()
    with httpx.Client(base_url=API, timeout=10) as client:
        def post(data, status):
            response = client.post("/packets", json=data)
            assert response.status_code == status, (status, response.status_code, response.text)
            return response.json()

        bad = str(uuid4())
        post({"message_id": bad, "device_id": 42, "A": "8"}, 422)
        assert not db.messages.find_one({"_id": bad})
        packets = []
        for i in range(12):
            if i == 6:
                packets.append({"device_id": 17, "A": 0})
            packets.append({"device_id": 42, "A": 8 if i else 5})
        for i, packet in enumerate(packets):
            packet["message_id"] = str(uuid4())
            receipt = post(packet, 202)
            if i == 3:
                retry = post(packet, 200)
                assert retry["duplicate"] and retry["seq"] == receipt["seq"]
                post({**packet, "A": 9}, 409)
    ids = [p["message_id"] for p in packets]
    selection = {"_id": {"$in": ids}}
    for _ in range(300):
        done = db.messages.count_documents({**selection, "published": True,
                                            "processed_at": {"$exists": True}})
        if done == len(ids):
            break
        time.sleep(0.1)
    assert done == len(ids), f"Completed {done}/{len(ids)} packets"
    docs = list(db.messages.find(selection).sort("seq", 1))
    assert [d["_id"] for d in docs] == ids
    expected = [(p["message_id"], "instant") for p in packets if p["device_id"] == 42 and p["A"] > 5]
    trigger = expected[9][0]
    expected.append((trigger, "sustained"))
    actual = [(a["message_id"], a["rule"]) for a in db.alerts.find({"message_id": {"$in": ids}})]
    assert sorted(actual) == sorted(expected), (actual, expected)
    print("PASS: 13 stored, 11 instant, 1 sustained at exceedance 10; HTTP 422/200/409 verified.")
    print("Compass filter for alerts:", '{"message_id": "' + trigger + '"}')
    print("Sequence range:", docs[0]["seq"], "to", docs[-1]["seq"])


if __name__ == "__main__":
    main()
