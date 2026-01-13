import unittest
from src.metrics.throughput import ThroughputMetric
from src.message_metadata import MessageMetadata

class TestThroughputMetric(unittest.TestCase):
    def test_valid_throughput(self):
        meta = MessageMetadata(job_id="test")
        metric = ThroughputMetric(
            value=150.5,
            unit="pcs/min",
            description="throughput",
            message_metadata=meta
        )
        self.assertEqual(metric.value, 150.5)
        self.assertEqual(metric.name, "throughput")

    def test_conversion(self):
        meta = MessageMetadata()
        metric = ThroughputMetric(
            value="100.5",
            unit="pcs/min",
            description="desc",
            message_metadata=meta
        )
        self.assertEqual(metric.value, 100.5)
