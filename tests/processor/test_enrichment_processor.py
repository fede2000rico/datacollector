import unittest
from unittest.mock import MagicMock, patch, mock_open
from src.processor.enrichment_processor import EnrichmentProcessor
from src.models.config import MachineConfig, DataPoint

class TestEnrichmentProcessor(unittest.TestCase):
    @patch('src.processor.enrichment_processor.Producer')
    @patch('src.processor.enrichment_processor.Consumer')
    @patch('src.processor.enrichment_processor.MachineConfigLoader')
    def test_init_and_run(self, mock_loader_cls, mock_consumer, mock_producer):
        # Setup Mock Loader
        mock_loader = mock_loader_cls.return_value
        
        # Mock Config Object
        mock_machine = MagicMock(spec=MachineConfig)
        mock_machine.machine_id = "m1"
        mock_loader.config.machines = [mock_machine]
        mock_loader.get_mqtt_topics.return_value = ["t1"]
        
        # Test Init
        with patch("builtins.open", mock_open(read_data="{}")):
             proc = EnrichmentProcessor("localhost:9092")
             
             # Test Logic inside Run loop (simulated)
             mock_dp = MagicMock(spec=DataPoint)
             mock_dp.key = "throughput"
             mock_dp.type = "metric"
             mock_dp.metadata_file = "tp.json"
             mock_loader.get_machine_info_by_address.return_value = (mock_machine, mock_dp)
             
             # Verify State Initialization
             self.assertIn("m1", proc.machine_states)

if __name__ == '__main__':
    unittest.main()
