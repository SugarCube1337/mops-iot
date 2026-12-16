import unittest

from pydantic import ValidationError

from iot.model import Event, Packet
from iot.rules import evaluate
from iot.simulator import sample


class RulesTest(unittest.TestCase):
    def test_strictly_greater(self):
        for value in [-1, 0, 5]:
            self.assertEqual(evaluate(42, value, [7] * 9), [])
        self.assertEqual(evaluate(42, 5.01, []), ["instant"])

    def test_only_device_42(self):
        self.assertEqual(evaluate(41, 12, [12] * 9), [])

    def test_only_tenth_packet(self):
        for i in range(1, 26):
            expected = ["instant"] + (["sustained"] if i == 10 else [])
            self.assertEqual(evaluate(42, 8, [8] * (i - 1)), expected)

    def test_reset_anywhere(self):
        for offset in range(9):
            history = [8] * 10
            history[offset] = 5
            self.assertEqual(evaluate(42, 6, history), ["instant"])

    def test_rearm(self):
        history = []
        triggers = []
        for i in range(24):
            value = sample(42, i, "demo")
            if "sustained" in evaluate(42, value, history):
                triggers.append(i + 1)
            history.insert(0, value)
        self.assertEqual(triggers, [11, 23])


class SchemaTest(unittest.TestCase):
    def test_strict_contract(self):
        for fields in ({"device_id": 0}, {"device_id": True}, {"device_id": "42"},
                       {"A": "6"}, {"A": False}, {"A": float("inf")}, {"A": float("nan")},
                       {"message_id": "bad-id"}, {"extra": 1}):
            with self.subTest(fields=fields), self.assertRaises(ValidationError):
                Packet(**({"device_id": 42, "A": 7} | fields))

    def test_event_requires_id_and_order(self):
        with self.assertRaises(ValidationError):
            Event(device_id=42, A=7, seq=1)
        with self.assertRaises(ValidationError):
            Event(**Packet(device_id=42, A=7).model_dump())

    def test_integer_value_and_uuid(self):
        first = Packet(device_id=42, A=7)
        self.assertEqual(first.A, 7.0)
        self.assertNotEqual(first.message_id, Packet(device_id=42, A=7).message_id)


if __name__ == "__main__":
    unittest.main()
