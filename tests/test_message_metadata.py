import unittest
from src.message_metadata import MessageMetadata

class TestMessageMetadata(unittest.TestCase):
    def test_defaults(self):
        meta = MessageMetadata()
        self.assertIsNone(meta.machine_id)
        self.assertIsNone(meta.job_id)

    def test_instantiation(self):
        meta = MessageMetadata(machine_id="m1", job_id="j1")
        self.assertEqual(meta.machine_id, "m1")
        self.assertEqual(meta.job_id, "j1")

if __name__ == '__main__':
    unittest.main()
