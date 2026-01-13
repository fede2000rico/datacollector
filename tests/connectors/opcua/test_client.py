import unittest
from unittest.mock import MagicMock, patch
from src.connectors.opcua.client import OPCUAConnector, MasterSubHandler
from src.connectors.opcua.config import OPCUAConfig

class TestOPCUAConnector(unittest.TestCase):
    def setUp(self):
        self.producer = MagicMock()
        self.config = OPCUAConfig(nodes={"pressure": "ns=2;i=2"})

    @patch('src.connectors.opcua.client.Client')
    def test_lifecycle(self, mock_client_cls):
        mock_client = MagicMock()
        mock_client_cls.return_value = mock_client
        
        connector = OPCUAConnector(self.config, self.producer)
        
        # We can simulate run logic manually or rely on mocks
        # Calling connector.run() would block in while loop unless we break it 
        # or mock running=False initially?
        connector.running = False
        connector.run()
        
        mock_client.connect.assert_called()
        mock_client.create_subscription.assert_called()

    def test_handler_datachange(self):
        node_map = {"pressure": "ns=2;i=2"}
        handler = MasterSubHandler(node_map, self.producer)
        
        # Mock Node
        mock_node = MagicMock()
        mock_node.nodeid.to_string.return_value = "ns=2;i=2"
        
        handler.datachange_notification(mock_node, 99.9, None)
        
        self.producer.send.assert_called_with("data_pressure", 99.9)

    def test_handler_unknown_node(self):
        node_map = {"pressure": "ns=2;i=2"}
        handler = MasterSubHandler(node_map, self.producer)
        
        mock_node = MagicMock()
        mock_node.nodeid.to_string.return_value = "ns=2;i=99" # Unknown
        
        handler.datachange_notification(mock_node, 99.9, None)
        
        self.producer.send.assert_not_called()
