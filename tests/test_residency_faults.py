"""Synthetic bridge faults. Live Spark checks run separately."""

import unittest
import weakref
from unittest.mock import MagicMock, patch

from sparko import residency as r
from sparko.api import Config, Snapshot
from sparko.eventlog import Stage
from sparko.telemetry import Ledger, Task


class Guards(unittest.TestCase):
    _frame: MagicMock
    local_classic: MagicMock
    _peek: MagicMock
    _builder: MagicMock

    def setUp(self) -> None:
        for key in ("_frame", "local_classic", "_peek", "_builder"):
            setattr(
                self, key, self.enterContext(patch.object(r, key, return_value=True))
            )
        self.frame = MagicMock()
        self.frame.isStreaming = False
        session = self.frame.sparkSession
        session.version = "3.5.10"
        self.sc = session.sparkContext
        self.full = r.Residency(r.Fill.MATERIALIZED, 1, 1, weakref.ref(self.sc), 7, 100)
        self.jvm = self.sc._jsc.sc.return_value
        self.slot = self.sc._jvm.java.lang.Class.forName.return_value.getDeclaredField.return_value
        self.slot.get.return_value = [1]
        self.rdd = MagicMock()
        self.rdd.id.return_value = 7
        self._peek.return_value = self.rdd

    def scan(self) -> int | None:
        return r.scan_rows(self.frame, before=self.full, after=self.full)

    def test_no_action_or_invented_decision(self) -> None:
        s = Snapshot(Config(), 0, 0, 0, False)
        self.assertIsNone(s.decision)
        self.assertFalse(s.mutation_enabled)
        self.frame.isStreaming = True
        self.assertEqual(r.inspect_cache(self.frame).fill, r.Fill.UNKNOWN)
        self._builder.assert_not_called()

    def test_registration_without_bounded_layout(self) -> None:
        self.jvm.isLocal.return_value = False
        self.assertEqual(r.inspect_cache(self.frame), r.Residency(r.Fill.REGISTERED))
        self.jvm.isLocal.return_value = True
        for parts in (None, (), range(129)):
            self.slot.get.return_value = parts
            self.assertEqual(
                r.inspect_cache(self.frame), r.Residency(r.Fill.REGISTERED)
            )
        self.jvm.env.assert_not_called()

    def test_replacement_during_block_read(self) -> None:
        changed = MagicMock()
        changed.id.return_value = 8
        for new in (changed, None, ConnectionError()):
            self._peek.side_effect = [self.rdd, new]
            self.assertEqual(r.inspect_cache(self.frame), r.Residency(r.Fill.UNKNOWN))
        self._builder.side_effect = KeyboardInterrupt
        with self.assertRaises(KeyboardInterrupt):
            r.inspect_cache(self.frame)

    def test_expired_evidence_and_broken_bridge(self) -> None:
        self.frame.sparkSession.version = "other"
        self.assertIsNone(self.scan())
        self._peek.assert_not_called()
        self.frame.sparkSession.version = "3.5.10"
        for item in (None, ConnectionError()):
            self._peek.side_effect = [item]
            self.assertIsNone(self.scan())

    def test_adaptive_and_stale_scans(self) -> None:
        plan = MagicMock()
        plan.getClass.return_value.getSimpleName.return_value = "AdaptiveSparkPlanExec"
        plan.isFinalPlan.return_value = False
        self._peek.return_value = plan
        self.assertIsNone(self.scan())
        plan.executedPlan.assert_not_called()
        plan.isFinalPlan.return_value = True
        child = plan.executedPlan.return_value
        child.getClass.return_value.getSimpleName.return_value = "InMemoryTableScanExec"
        child.metrics.return_value.apply.return_value.value.return_value = 100
        for rid, expected in [(9, None), (7, 100)]:
            self.rdd.id.return_value = rid
            self._peek.side_effect = [plan, self.rdd]
            self.assertEqual(self.scan(), expected)

    def test_excess_depth_or_fanout(self) -> None:
        self.rdd.getClass.return_value.getSimpleName.return_value = "ProjectExec"
        children = self.rdd.children.return_value
        children.apply.return_value = self.rdd
        for size in (0, 2, 1):
            children.size.return_value = size
            self.assertIsNone(self.scan())
        self.assertEqual(children.apply.call_count, 32)

    def test_impossible_winners(self) -> None:
        ledger = Ledger()
        ledger.app.stages[1, 0] = Stage(
            conflict=False, success=True, expected=1, winners={0}
        )
        ledger.tasks[1, 0, 0, 0] = Task(0, 1, 2, False, True, 10, 0, 0, 0)
        self.assertEqual(ledger.partitions(1, 0), {2: ledger.tasks[1, 0, 0, 0]})
        for index in (0, 1):
            key = (1, 0, index, 1)
            ledger.tasks[key] = Task(1, 1, 3, True, True, 20, 0, 0, 0)
            self.assertIsNone(ledger.partitions(1, 0))
            del ledger.tasks[key]

    def test_loss_requires_matching_observation(self) -> None:
        builder = MagicMock()
        builder.rowCountStats.return_value.value.return_value = 100
        self._builder.return_value = builder
        blocks = self.jvm.env.return_value.blockManager.return_value
        state = blocks.getStatus.return_value
        state.isDefined.return_value = False
        empty = r.inspect_cache(self.frame)
        self.assertEqual(
            (empty.fill, empty.present, empty.total), (r.Fill.REGISTERED, 0, 1)
        )
        self.assertEqual(
            r.inspect_cache(self.frame, previous=self.full).fill, r.Fill.EVICTED
        )
        self.rdd.id.return_value = 9
        self.assertEqual(
            r.inspect_cache(self.frame, previous=self.full).fill, r.Fill.REGISTERED
        )
        self.slot.get.return_value = [1, 2]
        state.isDefined.side_effect = [True, False, True, True]
        partial = r.inspect_cache(self.frame)
        full = r.inspect_cache(self.frame, previous=partial)
        self.assertEqual((partial.fill, partial.present), (r.Fill.PARTIAL, 1))
        self.assertEqual((full.fill, full.present), (r.Fill.MATERIALIZED, 2))
        self.assertIsNone(r.scan_rows(self.frame, before=partial, after=full))
        self.assertIsNone(r.scan_rows(self.frame, before=self.full, after=full))
        self.frame.unpersist.assert_not_called()
        self.frame.persist.assert_not_called()

    def test_absent_and_registered_must_remain_passive(self) -> None:
        self._builder.return_value = None
        self.assertEqual(r.inspect_cache(self.frame), r.Residency(r.Fill.ABSENT))
        self._peek.assert_not_called()
        self._builder.return_value = MagicMock()
        self._peek.return_value = None
        self.assertEqual(r.inspect_cache(self.frame), r.Residency(r.Fill.REGISTERED, 0))
        self.jvm.env.assert_not_called()
