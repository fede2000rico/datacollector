import unittest
from unittest.mock import MagicMock, patch
from src.connectors.kafka_producer import KafkaProducerWrapper

class TestKafkaProducer(unittest.TestCase):
    @patch('src.connectors.kafka_producer.KafkaProducer')
    def test_send(self, mock_producer_cls):
        mock_producer_instance = MagicMock()
        mock_producer_cls.return_value = mock_producer_instance
        
        wrapper = KafkaProducerWrapper('localhost:9092')
        wrapper.send('topic', {'k': 'v'})
        
        mock_producer_instance.send.assert_called_with('topic', {'k': 'v'})
