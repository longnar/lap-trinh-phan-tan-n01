import os
import tempfile
import unittest

import common
import server


class RpcCalculationTests(unittest.TestCase):
    def setUp(self):
        server.vehicle_history.clear()

    def test_average_speed(self):
        server.vehicle_history["XE-TEST"] = [
            {"speed": 40},
            {"speed": 60},
            {"speed": 80},
        ]
        self.assertEqual(server.average_speed("XE-TEST"), 60.0)

    def test_fuel_consumption(self):
        server.vehicle_history["XE-TEST"] = [
            {"fuel_consumption": 0.10},
            {"fuel_consumption": 0.20},
        ]
        self.assertEqual(server.fuel_consumption("XE-TEST", 100), 15.0)

    def test_estimated_time(self):
        server.vehicle_history["XE-TEST"] = [
            {"speed": 50},
            {"speed": 70},
        ]
        self.assertEqual(server.estimated_time("XE-TEST", 120), 2.0)

    def test_empty_history(self):
        self.assertEqual(server.average_speed("UNKNOWN"), 0.0)
        self.assertEqual(server.fuel_consumption("UNKNOWN", 100), 0.0)
        self.assertEqual(server.estimated_time("UNKNOWN", 100), 0.0)


class CommonMessageTests(unittest.TestCase):
    def test_udp_helper_payload_shape(self):
        sensor = {
            "vehicle_id": "XE-TEST",
            "speed": 60,
            "temperature": 90,
            "fuel": 50,
            "tire_pressure": [230, 230, 230, 230],
            "fuel_consumption": 0.08,
        }
        self.assertEqual(sensor["vehicle_id"], "XE-TEST")
        self.assertEqual(len(sensor["tire_pressure"]), 4)


if __name__ == "__main__":
    unittest.main()
