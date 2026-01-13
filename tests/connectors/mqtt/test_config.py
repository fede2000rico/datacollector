import unittest
from src.connectors.mqtt.config import MQTTConfig

class TestMQTTConfig(unittest.TestCase):
    def test_defaults(self):
        config = MQTTConfig(broker="localhost")
        self.assertEqual(config.broker, "localhost")
        self.assertEqual(config.port, 1883)
        self.assertEqual(config.keepalive, 60)
        self.assertEqual(config.topics, ["sensors/#"])
        
    def test_full_config(self):
        config = MQTTConfig(
            broker="1.2.3.4",
            port=8883,
            username="user",
            password="pwd",
            keepalive=30,
            topics=["t1", "t2"]
        )
        self.assertEqual(config.broker, "1.2.3.4")
        self.assertEqual(config.username, "user")
        self.assertEqual(config.topics, ["t1", "t2"])

if __name__ == '__main__':
    unittest.main()
