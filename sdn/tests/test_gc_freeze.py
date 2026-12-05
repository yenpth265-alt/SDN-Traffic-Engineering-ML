import gc
import unittest

from sdn.monitoring.gc_freeze import freezeStartupHeap


class TestGcFreeze(unittest.TestCase):
    def setUp(self):
        self.addCleanup(gc.unfreeze)

    def testDisabledByDefault(self):
        before = gc.get_freeze_count()
        self.assertIsNone(freezeStartupHeap({}))
        self.assertEqual(gc.get_freeze_count(), before)

    def testFreezesWhenEnabled(self):
        self.assertGreater(freezeStartupHeap({"SDN_GC_FREEZE": "1"}), 0)


if __name__ == "__main__":
    unittest.main()
