import unittest
from src.connectors.opcua.config import OPCUAConfig

class TestOPCUAConfig(unittest.TestCase):
    def test_default(self):
        config = OPCUAConfig()
        self.assertEqual(config.url, "opc.tcp://localhost:4840")
        self.assertEqual(config.nodes, {})

    def test_custom(self):
        config = OPCUAConfig(nodes={"k1": "nid1"})
        self.assertEqual(config.nodes["k1"], "nid1")
