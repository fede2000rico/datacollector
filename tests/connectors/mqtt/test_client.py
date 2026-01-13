import unittest
from unittest.mock import MagicMock, patch, call
from src.connectors.mqtt.client import MQTTConnector
from src.connectors.mqtt.config import MQTTConfig
from src.connectors.kafka_producer import KafkaProducerWrapper

class TestMQTTConnector(unittest.TestCase):
    def setUp(self):
        self.config = MQTTConfig(broker='localhost', topics=['t1', 't2'])
        self.producer = MagicMock(spec=KafkaProducerWrapper)
        
    @patch('src.connectors.mqtt.client.mqtt.Client')
    def test_lifecycle(self, mock_client_cls):
        mock_paho = MagicMock()
        mock_client_cls.return_value = mock_paho
        
        connector = MQTTConnector(self.config, self.producer)
        
        # Test On Connect
        connector.on_connect(mock_paho, None, None, 0)
        
        # Expect calls for both topics
        # Note: calls list order matters or use any_order
        mock_paho.subscribe.assert_has_calls([call('t1'), call('t2')])
        
    def test_message_forwarding(self):
        connector = MQTTConnector(self.config, self.producer)
        
        msg = MagicMock()
        msg.topic = "sensors/data_1"
        msg.payload = b'{"val": 100}'
        
        connector.on_message(None, None, msg)
        
        # Expect pass-through to same topic
        self.producer.send.assert_called_with("sensors/data_1", 100)
    
    def test_message_forwarding_raw(self):
        connector = MQTTConnector(self.config, self.producer)
        
        msg = MagicMock()
        msg.topic = "raw/topic"
        msg.payload = b'raw_payload'
        
        connector.on_message(None, None, msg)
        
        self.producer.send.assert_called_with("raw/topic", "raw_payload")

if __name__ == '__main__':
    unittest.main()
