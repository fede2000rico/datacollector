import unittest
from src.metrics.status import StatusMetric
from src.message_metadata import MessageMetadata

class TestStatusMetric(unittest.TestCase):
    def test_valid_status(self):
        meta = MessageMetadata(job_id="test")
        metric = StatusMetric(
            value=1,
            unit="code",
            description="status code",
            message_metadata=meta
        )
        self.assertEqual(metric.value, 1)
        self.assertEqual(metric.name, "status")

    def test_invalid_value_type(self):
        meta = MessageMetadata()
        with self.assertRaises(ValueError):
            StatusMetric(
                value="not_an_int",
                unit="code",
                description="desc",
                message_metadata=meta
            )
