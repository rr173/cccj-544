"""Tests for publishing a named branch into its working library.

Covers previewing a publish round (net experiment changes, both current
values, conflicts), adjudicated commits with publish numbers, per-round
baselines, idempotent resubmission, crash atomicity and recovery, and
interleaving publishes with merges and long-lived read views.
"""

import json
import os
import subprocess
import sys
import tempfile
import threading
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import ignisdb  # noqa: E402
from ignisdb import (  # noqa: E402
    MVCCStore,
    BranchNotFound,
    PublishError,
    PublishIdConflict,
    PublishPreview,
    PublishStale,
)

CHILD = os.path.join(
    os.path.dirname(os.path.abspath(__file__)), "_publish_crash_child.py"
)


class PublishTestBase(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.dir = self._tmp.name
        self.work = MVCCStore.open(self.dir)
        self._handles = []

    def tearDown(self):
        for db in self._handles:
            try:
                db.close()
            except Exception:
                pass
        self.work.close()
        self._tmp.cleanup()

    def track(self, db):
        self._handles.append(db)
        return db

    def reopen_all(self):
        """Close and reopen the working library and every tracked branch."""
        for db in self._handles:
            try:
                db.close()
            except Exception:
                pass
        self._handles = []
        self.work.close()
        self.work = MVCCStore.open(self.dir)
        return self.work


class PublishPreviewTest(PublishTestBase):
    def test_task_narrative_36_vs_30_across_reopen(self):
        # The experiment branch sets a parameter to 36 while the field
        # sets the same key to 30 in the working library; reopening both
        # sides still reads 36 and 30.
        self.work.put(b"sample_rate", b"25600")
        jia = self.track(self.work.create_branch("jia"))
        jia.put(b"sample_rate", b"36")
        self.work.put(b"sample_rate", b"30")
        self.reopen_all()
        jia = self.track(self.work.open_branch("jia"))
        self.assertEqual(jia.get(b"sample_rate"), b"36")
        self.assertEqual(self.work.get(b"sample_rate"), b"30")

        preview = jia.preview_publish()
        change = preview.changes[b"sample_rate"]
        self.assertTrue(change.conflict)
        self.assertEqual(change.branch_value, b"36")
        self.assertEqual(change.work_value, b"30")
        self.assertEqual(change.branch_baseline, b"25600")

        # Adjudicate for the experiment value; the working library sees it
        # and the branch keeps its own value.
        self.work.commit_publish(preview, "round-1", choices={b"sample_rate": "theirs"})
        self.assertEqual(self.work.get(b"sample_rate"), b"36")
        self.assertEqual(jia.get(b"sample_rate"), b"36")

    def test_preview_shows_net_changes_both_values_and_conflicts(self):
        self.work.put(b"sample_rate", b"25600")
        self.work.put(b"filter_cutoff", b"400")
        jia = self.track(self.work.create_branch("jia"))

        jia.put(b"sample_rate", b"36")
        self.work.put(b"sample_rate", b"30")  # both sides moved: conflict
        jia.put(b"filter_cutoff", b"500")     # branch-only: no conflict

        preview = jia.preview_publish()
        self.assertEqual(preview.branch, "jia")
        self.assertEqual(preview.base_round, 0)
        self.assertEqual(set(preview.keys), {b"sample_rate", b"filter_cutoff"})

        rate = preview.changes[b"sample_rate"]
        self.assertEqual(rate.branch_baseline, b"25600")
        self.assertEqual(rate.work_baseline, b"25600")
        self.assertEqual(rate.branch_value, b"36")
        self.assertEqual(rate.work_value, b"30")
        self.assertTrue(rate.conflict)

        cutoff = preview.changes[b"filter_cutoff"]
        self.assertEqual(cutoff.branch_value, b"500")
        self.assertEqual(cutoff.work_value, b"400")
        self.assertFalse(cutoff.conflict)
        self.assertEqual(preview.conflicts, [b"sample_rate"])

    def test_first_round_baseline_is_branch_creation_value(self):
        self.work.put(b"k", b"v0")
        jia = self.track(self.work.create_branch("jia"))
        # No change at all: nothing is publishable.
        self.assertEqual(len(jia.preview_publish()), 0)
        # Returning exactly to the creation value is not a net change.
        jia.put(b"k", b"v1")
        self.assertIn(b"k", jia.preview_publish().keys)
        jia.put(b"k", b"v0")
        self.assertEqual(len(jia.preview_publish()), 0)

    def test_conflict_requires_work_change_and_different_values(self):
        self.work.put(b"a", b"1")
        self.work.put(b"b", b"1")
        self.work.put(b"c", b"1")
        jia = self.track(self.work.create_branch("jia"))
        jia.put(b"a", b"2")
        jia.put(b"b", b"2")
        jia.put(b"c", b"2")
        # a: work moved to a different value -> conflict.
        self.work.put(b"a", b"9")
        # b: work moved to the SAME value as the branch -> no conflict.
        self.work.put(b"b", b"2")
        # c: work untouched -> no conflict.
        preview = jia.preview_publish()
        self.assertTrue(preview.changes[b"a"].conflict)
        self.assertFalse(preview.changes[b"b"].conflict)
        self.assertFalse(preview.changes[b"c"].conflict)

    def test_add_replace_delete_and_missing_vs_present(self):
        self.work.put(b"keep", b"old")
        self.work.put(b"gone", b"was-here")
        jia = self.track(self.work.create_branch("jia"))
        jia.put(b"new-key", b"born")     # add
        jia.put(b"keep", b"new")         # replace
        jia.delete(b"gone")              # delete
        preview = jia.preview_publish()
        self.assertEqual(preview.changes[b"new-key"].kind, "add")
        self.assertEqual(preview.changes[b"keep"].kind, "replace")
        self.assertEqual(preview.changes[b"gone"].kind, "delete")
        self.assertIsNone(preview.changes[b"gone"].branch_value)
        self.assertEqual(preview.changes[b"gone"].work_value, b"was-here")

        # A key the working library deleted while the branch kept it is a
        # conflict: missing and present are different states.
        self.work.delete(b"keep")
        preview = jia.preview_publish()
        self.assertTrue(preview.changes[b"keep"].conflict)
        self.assertIsNone(preview.changes[b"keep"].work_value)

        # Both sides adding the same new key with different values conflicts.
        jia.put(b"both-add", b"branch-v")
        self.work.put(b"both-add", b"work-v")
        preview = jia.preview_publish()
        self.assertTrue(preview.changes[b"both-add"].conflict)

    def test_work_only_changes_are_not_listed_and_do_not_block(self):
        self.work.put(b"a", b"1")
        jia = self.track(self.work.create_branch("jia"))
        jia.put(b"a", b"2")
        self.work.put(b"unrelated", b"work-only")
        preview = jia.preview_publish()
        self.assertNotIn(b"unrelated", preview.keys)
        # Publishing still works with writes outside the preview.
        result = self.work.commit_publish(preview, "r1")
        self.assertEqual(result.applied[b"a"], b"2")
        self.assertEqual(self.work.get(b"unrelated"), b"work-only")


class PublishCommitTest(PublishTestBase):
    def test_publish_applies_all_changes_atomically_and_keeps_branch(self):
        self.work.put(b"a", b"1")
        self.work.put(b"b", b"1")
        jia = self.track(self.work.create_branch("jia"))
        jia.put(b"a", b"2")
        jia.put(b"b", b"2")
        jia.put(b"c", b"new")

        before = self.work.begin()  # opened before the round
        preview = jia.preview_publish()
        result = self.work.commit_publish(preview, "round-1")

        # The old view is untouched; a fresh view sees the whole round.
        self.assertEqual(before.get(b"a"), b"1")
        self.assertIsNone(before.get(b"c"))
        after = self.work.begin()
        self.assertEqual(after.get(b"a"), b"2")
        self.assertEqual(after.get(b"b"), b"2")
        self.assertEqual(after.get(b"c"), b"new")
        before.abort()
        after.abort()

        # The branch keeps its own values; the round covered every key.
        self.assertEqual(jia.get(b"a"), b"2")
        self.assertEqual(
            result.applied, {b"a": b"2", b"b": b"2", b"c": b"new"}
        )
        self.assertEqual(result.round, 1)
        self.assertEqual(result.publish_id, "round-1")
        self.assertEqual(result.choices, {})

    def test_choices_decide_conflicts_and_baselines_advance(self):
        self.work.put(b"a", b"1")
        self.work.put(b"b", b"1")
        jia = self.track(self.work.create_branch("jia"))
        jia.put(b"a", b"2")
        jia.put(b"b", b"2")
        self.work.put(b"a", b"9")
        self.work.put(b"b", b"8")

        preview = jia.preview_publish()
        result = self.work.commit_publish(
            preview, "r1", choices={b"a": "theirs", b"b": "ours"}
        )
        self.assertEqual(self.work.get(b"a"), b"2")   # adopted experiment
        self.assertEqual(self.work.get(b"b"), b"8")   # kept working value
        self.assertEqual(result.choices, {b"a": "theirs", b"b": "ours"})
        self.assertEqual(result.applied[b"a"], b"2")
        self.assertEqual(result.applied[b"b"], b"8")

        # The round is adjudicated: with no further branch writes the next
        # preview is empty, even for the key that kept its working value.
        self.assertEqual(len(jia.preview_publish()), 0)

        # Baselines advanced per side: the kept-work key compares against
        # the reviewed experiment value (branch) and the kept value (work).
        jia.put(b"b", b"3")
        preview2 = jia.preview_publish()
        change = preview2.changes[b"b"]
        self.assertEqual(change.branch_baseline, b"2")
        self.assertEqual(change.work_baseline, b"8")
        self.assertFalse(change.conflict)  # work did not move since
        self.work.commit_publish(preview2, "r2")
        self.assertEqual(self.work.get(b"b"), b"3")

    def test_all_keep_work_round_is_still_adjudicated(self):
        self.work.put(b"a", b"1")
        jia = self.track(self.work.create_branch("jia"))
        jia.put(b"a", b"2")
        self.work.put(b"a", b"9")
        preview = jia.preview_publish()
        self.assertEqual(preview.conflicts, [b"a"])
        result = self.work.commit_publish(preview, "r1", choices={b"a": "ours"})
        # Working library unchanged, but the round happened.
        self.assertEqual(self.work.get(b"a"), b"9")
        self.assertEqual(result.applied[b"a"], b"9")
        self.assertEqual(len(jia.preview_publish()), 0)
        # A later experiment change compares against the reviewed value.
        jia.put(b"a", b"3")
        change = jia.preview_publish().changes[b"a"]
        self.assertEqual(change.branch_baseline, b"2")
        self.assertEqual(change.work_baseline, b"9")

    def test_choices_must_cover_exactly_the_conflicts(self):
        self.work.put(b"a", b"1")
        jia = self.track(self.work.create_branch("jia"))
        jia.put(b"a", b"2")
        self.work.put(b"a", b"9")
        preview = jia.preview_publish()
        with self.assertRaises(PublishError):
            self.work.commit_publish(preview, "r1")  # missing choice
        with self.assertRaises(PublishError):
            self.work.commit_publish(
                preview, "r1", choices={b"a": "ours", b"ghost": "theirs"}
            )
        with self.assertRaises(ValueError):
            self.work.commit_publish(preview, "r1", choices={b"a": "maybe"})
        # A single string applies one choice to every conflict.
        result = self.work.commit_publish(preview, "r1", choices="theirs")
        self.assertEqual(self.work.get(b"a"), b"2")
        self.assertEqual(result.choices, {b"a": "theirs"})

        # The PublishChoice constants are accepted as well.
        from ignisdb import PublishChoice

        jia.put(b"a", b"5")
        self.work.put(b"a", b"7")
        preview = jia.preview_publish()
        self.work.commit_publish(preview, "r2", choices={b"a": PublishChoice.KEEP})
        self.assertEqual(self.work.get(b"a"), b"7")

    def test_empty_round_is_allowed(self):
        jia = self.track(self.work.create_branch("jia"))
        preview = jia.preview_publish()
        self.assertEqual(len(preview), 0)
        result = self.work.commit_publish(preview, "r0")
        self.assertEqual(result.round, 1)
        self.assertEqual(result.applied, {})

    def test_publish_convenience_and_module_api(self):
        self.work.put(b"a", b"1")
        jia = self.track(self.work.create_branch("jia"))
        jia.put(b"a", b"2")
        # Branch-style one-shot publish.
        result = jia.publish("r1")
        self.assertEqual(self.work.get(b"a"), b"2")
        self.assertEqual(result.round, 1)

        jia.put(b"a", b"3")
        # Working-library style with a branch name.
        result = self.work.publish("jia", "r2")
        self.assertEqual(self.work.get(b"a"), b"3")

        jia.put(b"a", b"4")
        # Module-level helpers on an open store.
        preview = ignisdb.preview_publish(self.work, "jia")
        result = ignisdb.commit_publish(self.work, preview, "r3")
        self.assertEqual(self.work.get(b"a"), b"4")

        jia.put(b"a", b"5")
        result = ignisdb.publish(self.work, jia, "r4")
        self.assertEqual(self.work.get(b"a"), b"5")

        # Directory-based module helpers open short-lived handles.
        jia.put(b"a", b"6")
        preview = ignisdb.preview_publish(self.dir, "jia")
        self.assertEqual(preview.changes[b"a"].branch_value, b"6")
        result = ignisdb.commit_publish(self.dir, preview, "r5")
        self.assertEqual(result.applied[b"a"], b"6")
        self.assertEqual(self.work.get(b"a"), b"6")

    def test_preview_survives_serialization_for_resubmission(self):
        self.work.put(b"a", b"1")
        jia = self.track(self.work.create_branch("jia"))
        jia.put(b"a", b"2")
        preview = jia.preview_publish()
        blob = json.dumps(preview.to_dict())
        rebuilt = PublishPreview.from_dict(json.loads(blob))
        self.assertEqual(rebuilt.branch, "jia")
        self.assertEqual(rebuilt.base_round, 0)
        self.assertEqual(rebuilt.changes, preview.changes)
        result = self.work.commit_publish(rebuilt, "r1")
        self.assertEqual(self.work.get(b"a"), b"2")
        self.assertEqual(result.round, 1)

    def test_publish_rejected_for_non_branch_or_foreign_branch(self):
        plain = self.track(MVCCStore.open(os.path.join(self.dir, "plain-store")))
        with self.assertRaises(PublishError):
            plain.preview_publish()
        with self.assertRaises(PublishError):
            self.work.preview_publish(plain)
        with self.assertRaises(BranchNotFound):
            self.work.preview_publish("ghost")

        other_dir = tempfile.mkdtemp(dir=self.dir)
        other = self.track(MVCCStore.open(other_dir))
        foreign = self.track(other.create_branch("foreign"))
        with self.assertRaises(PublishError):
            self.work.preview_publish(foreign)


class PublishValidationTest(PublishTestBase):
    def _setup_conflict(self):
        self.work.put(b"a", b"1")
        self.work.put(b"b", b"1")
        jia = self.track(self.work.create_branch("jia"))
        jia.put(b"a", b"2")
        jia.put(b"b", b"2")
        return jia

    def test_stale_when_branch_value_changes_after_preview(self):
        jia = self._setup_conflict()
        preview = jia.preview_publish()
        jia.put(b"a", b"3")
        with self.assertRaises(PublishStale):
            self.work.commit_publish(preview, "r1")
        # Re-preview and the round goes through.
        fresh = jia.preview_publish()
        self.assertEqual(fresh.changes[b"a"].branch_value, b"3")
        self.work.commit_publish(fresh, "r1")
        self.assertEqual(self.work.get(b"a"), b"3")

    def test_stale_when_pending_key_set_changes(self):
        jia = self._setup_conflict()
        preview = jia.preview_publish()
        jia.put(b"c", b"new")  # a new pending key
        with self.assertRaises(PublishStale):
            self.work.commit_publish(preview, "r1")
        jia.delete(b"c")
        jia.put(b"a", b"1")  # reverting a key shrinks the pending set
        with self.assertRaises(PublishStale):
            self.work.commit_publish(preview, "r1")
        fresh = jia.preview_publish()
        self.assertEqual(fresh.keys, [b"b"])
        self.work.commit_publish(fresh, "r1")
        self.assertEqual(self.work.get(b"b"), b"2")
        self.assertEqual(self.work.get(b"a"), b"1")

    def test_stale_when_work_value_changes_after_preview(self):
        jia = self._setup_conflict()
        preview = jia.preview_publish()
        self.work.put(b"a", b"7")
        with self.assertRaises(PublishStale):
            self.work.commit_publish(preview, "r1")
        # Rewriting the same value does not stale the preview.
        preview = jia.preview_publish()
        self.work.put(b"a", b"7")
        # The working library moved, so "a" is now a conflict to adjudicate.
        self.assertTrue(preview.changes[b"a"].conflict)
        self.work.commit_publish(preview, "r1", choices={b"a": "theirs"})
        self.assertEqual(self.work.get(b"a"), b"2")

    def test_stale_when_newer_round_exists(self):
        jia = self._setup_conflict()
        first = jia.preview_publish()
        second = jia.preview_publish()
        self.work.commit_publish(first, "r1")
        with self.assertRaises(PublishStale):
            self.work.commit_publish(second, "r2")
        # A fresh preview is on the new epoch and can be published.
        jia.put(b"a", b"3")
        third = jia.preview_publish()
        self.assertEqual(third.base_round, 1)
        self.work.commit_publish(third, "r2")
        self.assertEqual(self.work.get(b"a"), b"3")

    def test_rejected_round_leaves_no_trace(self):
        jia = self._setup_conflict()
        preview = jia.preview_publish()
        jia.put(b"a", b"5")
        with self.assertRaises(PublishStale):
            self.work.commit_publish(preview, "r1")
        self.assertEqual(self.work.get(b"a"), b"1")
        self.assertEqual(self.work.get(b"b"), b"1")
        # The publish number is still free to use.
        fresh = jia.preview_publish()
        self.work.commit_publish(fresh, "r1")
        self.assertEqual(self.work.get(b"a"), b"5")


class PublishIdempotencyTest(PublishTestBase):
    def _round_one(self):
        self.work.put(b"a", b"1")
        jia = self.track(self.work.create_branch("jia"))
        jia.put(b"a", b"2")
        jia.put(b"b", b"new")
        preview = jia.preview_publish()
        result = self.work.commit_publish(preview, "round-1")
        return jia, preview, result

    def test_resend_same_submission_returns_original_result(self):
        jia, preview, result = self._round_one()
        seq_after = self.work.sequence
        again = self.work.commit_publish(preview, "round-1")
        self.assertEqual(again, result)
        self.assertEqual(self.work.sequence, seq_after)  # nothing re-applied

    def test_same_id_with_different_proposal_or_choices_rejected(self):
        self.work.put(b"a", b"1")
        jia = self.track(self.work.create_branch("jia"))
        jia.put(b"a", b"2")
        self.work.put(b"a", b"9")  # conflict
        preview = jia.preview_publish()
        self.work.commit_publish(preview, "r1", choices={b"a": "ours"})
        # Same id, different choices.
        with self.assertRaises(PublishIdConflict):
            self.work.commit_publish(preview, "r1", choices={b"a": "theirs"})
        # Same id, different proposal.
        jia.put(b"a", b"3")
        other = jia.preview_publish()
        with self.assertRaises(PublishIdConflict):
            self.work.commit_publish(other, "r1")
        # A different id on the current state still works.
        fresh = jia.preview_publish()
        self.work.commit_publish(fresh, "r2")
        self.assertEqual(self.work.get(b"a"), b"3")

    def test_resend_after_reopen_preserves_later_writes_and_rounds(self):
        jia, preview, result = self._round_one()
        proposal_doc = preview.to_dict()
        choices = dict(result.choices)

        # Later writes and a second round happen before the restart.
        self.work.put(b"later", b"work-write")
        jia.put(b"a", b"3")
        second = jia.preview_publish()
        result2 = self.work.commit_publish(second, "round-2")
        self.assertEqual(result2.round, 2)

        self.reopen_all()
        jia2 = self.track(self.work.open_branch("jia"))

        # Resending the original submission returns the original result.
        rebuilt = PublishPreview.from_dict(proposal_doc)
        again = self.work.commit_publish(rebuilt, "round-1", choices=choices)
        self.assertEqual(again, result)
        # Everything after it is preserved.
        self.assertEqual(self.work.get(b"later"), b"work-write")
        self.assertEqual(self.work.get(b"a"), b"3")
        self.assertEqual(jia2.get(b"a"), b"3")
        # And the same number with a different proposal is still rejected.
        with self.assertRaises(PublishIdConflict):
            self.work.commit_publish(jia2.preview_publish(), "round-1")

    def test_rounds_and_baselines_survive_reopen(self):
        self.work.put(b"a", b"1")
        jia = self.track(self.work.create_branch("jia"))
        jia.put(b"a", b"2")
        self.work.put(b"a", b"9")
        self.work.commit_publish(
            jia.preview_publish(), "r1", choices={b"a": "ours"}
        )
        self.reopen_all()
        jia2 = self.track(self.work.open_branch("jia"))
        # Baselines were adjudicated: nothing to publish.
        self.assertEqual(len(jia2.preview_publish()), 0)
        jia2.put(b"a", b"3")
        change = jia2.preview_publish().changes[b"a"]
        self.assertEqual(change.branch_baseline, b"2")
        self.assertEqual(change.work_baseline, b"9")
        self.assertEqual(change.work_value, b"9")
        self.assertFalse(change.conflict)


class PublishMergeInterleaveTest(PublishTestBase):
    def test_two_read_views_across_merges_and_two_rounds(self):
        self.work.put(b"k", b"w0")
        jia = self.track(self.work.create_branch("jia"))

        view1 = self.work.begin()  # opened before round 1
        jia.put(b"k", b"j1")
        jia.publish("r1")
        view2 = self.work.begin()  # opened between the rounds

        self.work.merge()
        jia.merge()
        self.assertEqual(view1.get(b"k"), b"w0")
        self.assertEqual(view2.get(b"k"), b"j1")

        jia.put(b"k", b"j2")
        jia.publish("r2")
        self.work.merge()
        jia.merge()

        # Both views still read their open-time values after both merges.
        self.assertEqual(view1.get(b"k"), b"w0")
        self.assertEqual(view2.get(b"k"), b"j1")
        self.assertEqual(self.work.get(b"k"), b"j2")
        view1.abort()
        view2.abort()

        # And the whole history survives a reopen.
        self.reopen_all()
        jia2 = self.track(self.work.open_branch("jia"))
        self.assertEqual(self.work.get(b"k"), b"j2")
        self.assertEqual(jia2.get(b"k"), b"j2")
        self.assertEqual(len(jia2.preview_publish()), 0)

    def test_publish_and_commits_complete_during_merges(self):
        self.work.put(b"k", b"w0")
        jia = self.track(self.work.create_branch("jia"))
        jia.put(b"k", b"j1")
        jia.put(b"heavy", os.urandom(4096))

        # A publish lands while the WORKING LIBRARY is mid-merge.
        fired = threading.Event()
        errors = []

        def publish_mid_merge():
            try:
                fired.wait(5)
                jia.publish("r1")
                self.work.put(b"plain", b"c1")  # normal commit too
            except Exception as exc:  # pragma: no cover
                errors.append(exc)

        t = threading.Thread(target=publish_mid_merge)
        t.start()
        old_hook = self.work._crash_hook

        def hook(point):
            if point == "snapshot_durable":
                fired.set()
            old_hook(point)

        self.work._crash_hook = hook
        self.work.merge()
        self.work._crash_hook = old_hook
        t.join(10)
        self.assertEqual(errors, [])
        self.assertFalse(t.is_alive())
        self.assertEqual(self.work.get(b"k"), b"j1")
        self.assertEqual(self.work.get(b"plain"), b"c1")

        # A publish lands while the BRANCH is mid-merge.
        jia.put(b"k", b"j2")
        fired2 = threading.Event()

        def publish_mid_branch_merge():
            try:
                fired2.wait(5)
                jia.publish("r2")
            except Exception as exc:  # pragma: no cover
                errors.append(exc)

        t2 = threading.Thread(target=publish_mid_branch_merge)
        t2.start()
        old_jia_hook = jia._crash_hook

        def jia_hook(point):
            if point == "snapshot_durable":
                fired2.set()
            old_jia_hook(point)

        jia._crash_hook = jia_hook
        jia.merge()
        jia._crash_hook = old_jia_hook
        t2.join(10)
        self.assertEqual(errors, [])
        self.assertFalse(t2.is_alive())
        self.assertEqual(self.work.get(b"k"), b"j2")
        self.assertEqual(jia.get(b"k"), b"j2")

        # Everything is consistent after a reopen.
        self.reopen_all()
        jia2 = self.track(self.work.open_branch("jia"))
        self.assertEqual(self.work.get(b"k"), b"j2")
        self.assertEqual(self.work.get(b"plain"), b"c1")
        self.assertEqual(jia2.get(b"k"), b"j2")
        self.assertEqual(len(jia2.preview_publish()), 0)

    def test_ledger_survives_merge_and_reopen_without_data_writes(self):
        # A keep-all-work round writes no data frames; the ledger must
        # still survive merges and restarts.
        self.work.put(b"a", b"1")
        jia = self.track(self.work.create_branch("jia"))
        jia.put(b"a", b"2")
        self.work.put(b"a", b"9")
        self.work.commit_publish(
            jia.preview_publish(), "r1", choices={b"a": "ours"}
        )
        self.work.merge()  # ledger-only layer
        self.work.merge()  # and again with nothing new at all
        self.reopen_all()
        jia2 = self.track(self.work.open_branch("jia"))
        self.assertEqual(self.work.get(b"a"), b"9")
        self.assertEqual(len(jia2.preview_publish()), 0)
        # The publish number still resolves to the original round.
        with self.assertRaises(PublishIdConflict):
            self.work.commit_publish(jia2.preview_publish(), "r1")
        # Sequence numbers keep moving after a publish-only round.
        self.work.put(b"after", b"1")
        self.reopen_all()
        self.assertEqual(self.work.get(b"after"), b"1")
        self.assertEqual(self.work.get(b"a"), b"9")

    def test_resend_after_merge_and_reopen_returns_original_result(self):
        self.work.put(b"a", b"1")
        jia = self.track(self.work.create_branch("jia"))
        jia.put(b"a", b"2")
        jia.put(b"b", b"new")
        preview = jia.preview_publish()
        proposal_doc = preview.to_dict()
        result = self.work.commit_publish(preview, "r1")
        self.work.merge()  # ledger moves into a layer snapshot
        self.work.put(b"later", b"1")
        self.reopen_all()
        self.track(self.work.open_branch("jia"))
        rebuilt = PublishPreview.from_dict(proposal_doc)
        again = self.work.commit_publish(rebuilt, "r1")
        self.assertEqual(again, result)
        self.assertEqual(self.work.get(b"later"), b"1")
        self.assertEqual(self.work.get(b"a"), b"2")

    def test_published_delete_survives_work_merge_and_reopen(self):
        self.work.put(b"gone", b"here")
        self.work.put(b"stay", b"1")
        jia = self.track(self.work.create_branch("jia"))
        jia.delete(b"gone")
        jia.put(b"stay", b"2")
        jia.publish("r1")
        self.assertIsNone(self.work.get(b"gone"))
        self.work.merge()
        self.assertIsNone(self.work.get(b"gone"))
        self.assertEqual(self.work.get(b"stay"), b"2")
        self.reopen_all()
        self.assertIsNone(self.work.get(b"gone"))
        self.assertEqual(self.work.get(b"stay"), b"2")

    def test_merges_between_preview_and_commit_do_not_stale(self):
        self.work.put(b"a", b"1")
        jia = self.track(self.work.create_branch("jia"))
        jia.put(b"a", b"2")
        preview = jia.preview_publish()
        jia.merge()
        self.work.merge()
        # Merges reorganize disk but change no values: the preview holds.
        result = self.work.commit_publish(preview, "r1")
        self.assertEqual(result.applied[b"a"], b"2")
        self.assertEqual(self.work.get(b"a"), b"2")

    def test_empty_merges_after_a_round_do_not_clobber_layers(self):
        # A merge with no new commits must not rewrite the previous delta
        # layer (the ledger-only layer name derives from the head sequence).
        self.work.put(b"k", b"v1")
        self.work.merge()
        jia = self.track(self.work.create_branch("jia"))
        jia.put(b"k", b"v2")
        jia.publish("r1")
        view = self.work.begin()
        self.work.put(b"x", b"1")
        self.work.merge()
        self.work.merge()
        self.work.merge()
        self.assertEqual(self.work.get(b"k"), b"v2")
        self.assertEqual(self.work.get(b"x"), b"1")
        view.abort()
        self.reopen_all()
        jia2 = self.track(self.work.open_branch("jia"))
        self.assertEqual(self.work.get(b"k"), b"v2")
        self.assertEqual(self.work.get(b"x"), b"1")
        self.assertEqual(len(jia2.preview_publish()), 0)

    def test_publish_then_merge_then_second_round_reopen(self):
        self.work.put(b"a", b"1")
        jia = self.track(self.work.create_branch("jia"))
        jia.put(b"a", b"2")
        jia.publish("r1")
        self.work.merge()
        jia.put(b"a", b"3")
        jia.put(b"b", b"new")
        jia.publish("r2")
        jia.merge()
        self.work.merge()
        self.reopen_all()
        jia2 = self.track(self.work.open_branch("jia"))
        self.assertEqual(self.work.get(b"a"), b"3")
        self.assertEqual(self.work.get(b"b"), b"new")
        self.assertEqual(jia2.get(b"a"), b"3")
        self.assertEqual(len(jia2.preview_publish()), 0)
        # Both publish numbers remain idempotent.
        with self.assertRaises(PublishIdConflict):
            self.work.commit_publish(jia2.preview_publish(), "r1")
        with self.assertRaises(PublishIdConflict):
            self.work.commit_publish(jia2.preview_publish(), "r2")


class PublishCrashTest(unittest.TestCase):
    def _run_child(self, *cmd_args):
        env = dict(
            os.environ,
            PYTHONPATH=os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
        )
        return subprocess.run(
            [sys.executable, "-I", CHILD, *cmd_args],
            env=env,
            capture_output=True,
            text=True,
            timeout=120,
        )

    def test_torn_round_never_happened(self):
        with tempfile.TemporaryDirectory() as d:
            proc = self._run_child("torn-round", d)
            self.assertEqual(proc.returncode, 95, proc.stderr)

            work = MVCCStore.open(d)
            try:
                # The partial round left no data and no ledger behind.
                self.assertEqual(work.get(b"sample_rate"), b"25600")
                jia = work.open_branch("jia")
                try:
                    preview = jia.preview_publish()
                    self.assertEqual(preview.keys, [b"sample_rate"])
                    # The round can be previewed and published normally.
                    result = work.commit_publish(preview, "r1")
                    self.assertEqual(result.round, 1)
                    self.assertEqual(work.get(b"sample_rate"), b"36")
                finally:
                    jia.close()
            finally:
                work.close()

            work = MVCCStore.open(d)
            try:
                self.assertEqual(work.get(b"sample_rate"), b"36")
            finally:
                work.close()

    def test_complete_unanswered_round_applies_wholesale(self):
        with tempfile.TemporaryDirectory() as d:
            proc = self._run_child("unanswered-round", d)
            self.assertEqual(proc.returncode, 94, proc.stderr)
            proposal_doc = json.loads(proc.stdout.strip())

            work = MVCCStore.open(d)
            try:
                # The fully flushed round applied as a whole on reopen.
                self.assertEqual(work.get(b"sample_rate"), b"36")
                self.assertEqual(work.get(b"filter_cutoff"), b"500")
                jia = work.open_branch("jia")
                try:
                    self.assertEqual(jia.get(b"sample_rate"), b"36")
                    # The round was adjudicated: nothing left to publish.
                    self.assertEqual(len(jia.preview_publish()), 0)
                finally:
                    jia.close()

                # Resending the same submission returns the original result.
                rebuilt = PublishPreview.from_dict(proposal_doc)
                result = work.commit_publish(
                    rebuilt, "round-1", choices={b"sample_rate": "theirs"}
                )
                self.assertEqual(result.round, 1)
                self.assertEqual(result.applied[b"sample_rate"], b"36")
                self.assertEqual(result.applied[b"filter_cutoff"], b"500")
                # Same number with a different proposal is rejected.
                with self.assertRaises(PublishIdConflict):
                    work.commit_publish(rebuilt, "round-1", choices={b"sample_rate": "ours"})
            finally:
                work.close()

    def test_crash_after_apply_still_recovers_one_consistent_result(self):
        # The process dies after the round is durable and applied in
        # memory but before the caller is answered: reopening shows the
        # data, the baselines and the publish-number result together.
        with tempfile.TemporaryDirectory() as d:
            proc = self._run_child("unanswered-round", d, "after_apply")
            self.assertEqual(proc.returncode, 94, proc.stderr)
            proposal_doc = json.loads(proc.stdout.strip())

            work = MVCCStore.open(d)
            try:
                self.assertEqual(work.get(b"sample_rate"), b"36")
                self.assertEqual(work.get(b"filter_cutoff"), b"500")
                jia = work.open_branch("jia")
                try:
                    self.assertEqual(len(jia.preview_publish()), 0)
                finally:
                    jia.close()
                rebuilt = PublishPreview.from_dict(proposal_doc)
                result = work.commit_publish(
                    rebuilt, "round-1", choices={b"sample_rate": "theirs"}
                )
                self.assertEqual(result.round, 1)
                self.assertEqual(result.applied[b"sample_rate"], b"36")
            finally:
                work.close()

    def test_interleaved_crash_preserves_confirmed_rounds_and_commits(self):
        with tempfile.TemporaryDirectory() as d:
            proc = self._run_child("interleave-crash", d)
            self.assertEqual(proc.returncode, 94, proc.stderr)
            proposal_doc = json.loads(proc.stdout.strip())

            work = MVCCStore.open(d)
            try:
                # Round 1, the normal commit and round 2 all survived.
                self.assertEqual(work.get(b"p"), b"j2")
                self.assertEqual(work.get(b"plain"), b"c1")
                jia = work.open_branch("jia")
                try:
                    self.assertEqual(jia.get(b"p"), b"j2")
                    self.assertEqual(len(jia.preview_publish()), 0)

                    # Round 2's number returns its original result.
                    rebuilt = PublishPreview.from_dict(proposal_doc)
                    result = work.commit_publish(rebuilt, "r2")
                    self.assertEqual(result.round, 2)
                    self.assertEqual(result.applied[b"p"], b"j2")

                    # Previewing and publishing keep working after recovery.
                    jia.put(b"p", b"j3")
                    preview = jia.preview_publish()
                    self.assertEqual(preview.base_round, 2)
                    self.assertEqual(preview.changes[b"p"].branch_baseline, b"j2")
                    result3 = work.commit_publish(preview, "r3")
                    self.assertEqual(result3.round, 3)
                    self.assertEqual(work.get(b"p"), b"j3")
                finally:
                    jia.close()
            finally:
                work.close()

            work = MVCCStore.open(d)
            try:
                self.assertEqual(work.get(b"p"), b"j3")
                self.assertEqual(work.get(b"plain"), b"c1")
            finally:
                work.close()


class PublishSharedHandleTest(PublishTestBase):
    def test_deletion_after_live_branch_merge_is_still_publishable(self):
        self.work.put(b"gone", b"was-here")
        self.work.put(b"stay", b"1")
        jia = self.track(self.work.create_branch("jia"))
        jia.delete(b"gone")
        jia.put(b"stay", b"2")
        jia.merge()  # live merge trims the tombstone from branch memory
        jia.delete(b"stay")
        jia.merge()
        # Both deletions are still net changes against the creation values.
        preview = jia.preview_publish()
        self.assertEqual(preview.changes[b"gone"].kind, "delete")
        self.assertEqual(preview.changes[b"stay"].kind, "delete")
        result = self.work.commit_publish(preview, "r1")
        self.assertIsNone(result.applied[b"gone"])
        self.assertIsNone(result.applied[b"stay"])
        self.assertIsNone(self.work.get(b"gone"))
        self.assertIsNone(self.work.get(b"stay"))
        self.assertEqual(len(jia.preview_publish()), 0)

    def test_publish_counts_as_a_write_for_open_work_transactions(self):
        from ignisdb import ConflictError

        self.work.put(b"a", b"1")
        jia = self.track(self.work.create_branch("jia"))
        jia.put(b"a", b"2")
        reader = self.work.begin()
        self.assertEqual(reader.get(b"a"), b"1")
        jia.publish("r1")
        # The publish touched "a": the open transaction now conflicts.
        with self.assertRaises(ConflictError):
            reader.put(b"other", b"x")
            reader.commit()
        reader.abort()
        # A key outside the round does not conflict.
        reader2 = self.work.begin()
        self.assertEqual(reader2.get(b"outside"), None)
        jia.put(b"b", b"1")
        jia.publish("r2")
        reader2.put(b"fine", b"1")
        reader2.commit()
        self.assertEqual(self.work.get(b"fine"), b"1")

    def test_branch_created_after_publish_sees_published_baseline(self):
        self.work.put(b"a", b"1")
        jia = self.track(self.work.create_branch("jia"))
        jia.put(b"a", b"2")
        jia.publish("r1")
        self.work.merge()
        # A branch forked now starts from the published values.
        yi = self.track(self.work.create_branch("yi"))
        self.assertEqual(yi.get(b"a"), b"2")
        self.assertEqual(len(yi.preview_publish()), 0)
        yi.put(b"a", b"3")
        change = yi.preview_publish().changes[b"a"]
        self.assertEqual(change.branch_baseline, b"2")
        self.assertEqual(change.work_baseline, b"2")

    def test_commit_with_closed_branch_handle_resolves_by_name(self):
        self.work.put(b"a", b"1")
        jia = self.work.create_branch("jia")
        jia.put(b"a", b"2")
        preview = jia.preview_publish()
        jia.close()  # the handle inside the preview is now closed
        result = self.work.commit_publish(preview, "r1")
        self.assertEqual(result.applied[b"a"], b"2")
        self.assertEqual(self.work.get(b"a"), b"2")

    def test_class_style_branch_finds_the_open_working_library(self):
        self.work.put(b"a", b"1")
        self.track(self.work.create_branch("jia")).close()
        # Class-style reopen has no parent handle; it must resolve the
        # already-open working library instead of double-opening it.
        jia = self.track(MVCCStore.open_branch(self.dir, "jia"))
        jia.put(b"a", b"2")
        preview = jia.preview_publish()
        self.assertEqual(preview.changes[b"a"].work_value, b"1")
        jia.publish("r1")
        self.assertEqual(self.work.get(b"a"), b"2")

    def test_branch_opened_by_directory_publishes_to_parent(self):
        self.work.put(b"a", b"1")
        self.track(self.work.create_branch("jia")).close()
        direct = self.track(
            MVCCStore.open(os.path.join(self.dir, "branches", "jia"))
        )
        direct.put(b"a", b"2")
        preview = direct.preview_publish()
        self.assertEqual(preview.branch, "jia")
        direct.publish("r1")
        self.assertEqual(self.work.get(b"a"), b"2")

    def test_publish_ids_are_independent_per_branch(self):
        self.work.put(b"a", b"1")
        jia = self.track(self.work.create_branch("jia"))
        yi = self.track(self.work.create_branch("yi"))
        jia.put(b"a", b"2")
        yi.put(b"a", b"3")
        r1 = jia.publish("round-1")
        # Same number on a different branch is fine.  The working library
        # moved to jia's value, so yi's round is a conflict to adjudicate.
        r2 = yi.publish("round-1", choices={b"a": "theirs"})
        self.assertEqual(r1.round, 1)
        self.assertEqual(r2.round, 1)
        self.assertEqual(self.work.get(b"a"), b"3")
        # Each branch's ledger is independent.
        self.assertEqual(len(jia.preview_publish()), 0)
        self.assertEqual(len(yi.preview_publish()), 0)


if __name__ == "__main__":
    unittest.main()
