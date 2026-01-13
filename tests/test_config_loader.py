import unittest
from unittest.mock import mock_open, patch
from src.config_loader import MachineConfigLoader
from src.models.config import GlobalConfig

class TestMachineConfigLoader(unittest.TestCase):
    def test_load_mqtt_topics(self):
        yaml_content = """
        machines:
          - machine_id: "m1"
            data_points:
              - key: "throughput"
                type: "metric"
                metadata_file: "tp.json"
                source:
                  protocol: "mqtt"
                  topic: "topic/1"
        """
        with patch("builtins.open", mock_open(read_data=yaml_content)):
            with patch("os.path.exists", return_value=True):
                loader = MachineConfigLoader()
                topics = loader.get_mqtt_topics()
                self.assertEqual(topics, ["topic/1"])
                
    def test_get_machine_info(self):
        yaml_content = """
        machines:
          - machine_id: "m1"
            data_points:
              - key: "throughput"
                type: "metric"
                metadata_file: "tp.json"
                source:
                  protocol: "mqtt"
                  topic: "topic/1"
        """
        with patch("builtins.open", mock_open(read_data=yaml_content)):
            with patch("os.path.exists", return_value=True):
                loader = MachineConfigLoader()
                m, dp = loader.get_machine_info_by_address("mqtt", "topic/1")
                self.assertIsNotNone(m)
                self.assertEqual(m.machine_id, "m1")
                self.assertEqual(dp.key, "throughput")

                m, dp = loader.get_machine_info_by_address("mqtt", "wrong")
                self.assertIsNone(m)

if __name__ == '__main__':
    unittest.main()
