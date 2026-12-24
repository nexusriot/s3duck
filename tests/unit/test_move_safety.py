"""The copied-key manifest is the only deletion target for a folder move."""

import threading
import types
import unittest
from unittest.mock import Mock

from model import DeleteRefused, ReadOnlyError, TransferCancelled
from tests.support import _ensure_qapp, make_model
from workers.transfer import Worker
from core.locations import build_profile_copy_job, move_overlap, same_store


class ExactDeleteTests(unittest.TestCase):
    def test_folder_markers_are_exact_keys_and_batches_never_list(self):
        model = make_model(bucket="bucket")
        model._client = types.SimpleNamespace(delete_objects=Mock(return_value={}))
        model.DELETE_BATCH_SIZE = 2
        model.get_keys = Mock(side_effect=AssertionError("manifest was expanded"))
        keys = ["source/", "source/old.txt", "source/sub/"]
        model.delete_exact(keys)
        batches = model._client.delete_objects.call_args_list
        self.assertEqual([len(c.kwargs["Delete"]["Objects"]) for c in batches], [2, 1])
        deleted = [obj["Key"] for call in batches for obj in call.kwargs["Delete"]["Objects"]]
        self.assertEqual(deleted, keys)
        model.get_keys.assert_not_called()

    def test_cancel_and_read_only_prevent_any_deletion(self):
        model = make_model(bucket="bucket")
        model._client = types.SimpleNamespace(delete_objects=Mock(return_value={}))
        cancelled = threading.Event()
        cancelled.set()
        with self.assertRaises(TransferCancelled):
            model.delete_exact(["a"], cancel_event=cancelled)
        model.read_only = True
        with self.assertRaises(ReadOnlyError):
            model.delete_exact(["a"])
        model._client.delete_objects.assert_not_called()

    def test_partial_service_failure_is_reported(self):
        model = make_model(bucket="bucket")
        model._client = types.SimpleNamespace(delete_objects=Mock(return_value={
            "Errors": [{"Key": "source/old.txt", "Code": "AccessDenied"}]}))
        with self.assertRaises(DeleteRefused):
            model.delete_exact(["source/old.txt"])


class MoveManifestTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.app = _ensure_qapp()

    def test_missing_copy_manifest_never_falls_back_to_recursive_delete(self):
        model = types.SimpleNamespace(
            copy_prefix=Mock(return_value=None), delete=Mock(), delete_exact=Mock())
        worker = Worker(model, [("source/", "target/", True, None)])
        errors = []
        worker.error.connect(errors.append)
        worker.move()
        self.assertTrue(errors)
        model.delete.assert_not_called()
        model.delete_exact.assert_not_called()

    def test_empty_folder_manifest_does_not_trigger_recursive_delete(self):
        model = types.SimpleNamespace(
            copy_prefix=Mock(return_value=[]), delete=Mock(), delete_exact=Mock())
        worker = Worker(model, [("source/", "target/", True, None)])
        errors = []
        worker.error.connect(errors.append)
        worker.move()
        self.assertEqual(errors, [])
        model.delete.assert_not_called()
        self.assertEqual(model.delete_exact.call_args.args, ([],))

    def test_profile_copy_keeps_empty_root_folder_marker_in_manifest(self):
        model = make_model(bucket="bucket")
        model.get_keys = Mock(return_value=[("source/", 0)])
        target = types.SimpleNamespace(_guard_write=Mock(), create_folder=Mock())
        self.assertEqual(model.copy_prefix_to_model("source/", target, "target/"),
                         ["source/"])
        target.create_folder.assert_called_once_with("target/", log_fn=None)


class AliasProfileMoveTests(unittest.TestCase):
    """REGRESSION (data loss): two profiles on one bucket of one account --
    an alias with the same keys, or the window switched to the profile the
    pane shows -- made "move data/ into data/" copy into data/data/ and then
    delete data/, copies included."""

    @classmethod
    def setUpClass(cls):
        cls._app = _ensure_qapp()

    def test_overlap_rules(self):
        self.assertEqual(move_overlap([("data/", "data/data/", True)]),
                         ("data/", "data/data/"))
        self.assertEqual(move_overlap([("a.txt", "a.txt", False)]),
                         ("a.txt", "a.txt"))
        self.assertEqual(move_overlap([("data/data/", "data/", True)]),
                         ("data/data/", "data/"))
        self.assertIsNone(move_overlap([("a/", "b/a/", True),
                                        ("x.txt", "b/x.txt", False)]))

    def test_same_store(self):
        a = make_model(bucket="b")
        b = make_model(bucket="b")
        self.assertTrue(same_store(a, b))
        self.assertFalse(same_store(a, make_model(bucket="other")))
        self.assertFalse(same_store(a, make_model(bucket="b", access_key="AK2")))
        self.assertFalse(same_store(
            a, make_model(bucket="b", endpoint_url="http://minio:9000")))

    def _worker(self, src, dst, job):
        calls = []
        src.copy_to_model = lambda *a, **kw: calls.append(("copy",) + a[:1])
        def copy_prefix(key, *_args, **_kwargs):
            calls.append(("copy", key))
            return [key + "copied.txt"]
        src.copy_prefix_to_model = copy_prefix
        src.delete = lambda key, **kw: calls.append(("delete", key))
        src.delete_exact = lambda keys, **kw: [src.delete(key) for key in keys]
        worker = Worker(src, job, dest_model=dst)
        errors = []
        worker.error.connect(errors.append)
        worker.move_to_profile()
        return calls, errors

    def test_an_overlapping_move_on_one_store_writes_nothing(self):
        job = build_profile_copy_job([("data", "data/", True)], "data/")
        calls, errors = self._worker(make_model(bucket="b"),
                                     make_model(bucket="b"), job)
        self.assertEqual(calls, [])
        self.assertIn("overlaps", errors[0])

    def test_the_same_keys_in_another_bucket_move_normally(self):
        job = build_profile_copy_job([("data", "data/", True)], "data/")
        calls, errors = self._worker(make_model(bucket="b"),
                                     make_model(bucket="other"), job)
        self.assertEqual(errors, [])
        self.assertEqual(calls, [("copy", "data/"), ("delete", "data/copied.txt")])


class SlashKeyWithABodyTests(unittest.TestCase):
    """REGRESSION (data loss on a cross-profile move): S3 allows an object
    whose key ends in "/" to have a body. The folder copy recreated every
    such key as an empty placeholder and still put it in the manifest, so
    the move then deleted the only copy of its bytes."""

    def _copy(self, listing):
        model = make_model(bucket="bucket")
        model.get_keys = Mock(return_value=listing)
        model.copy_to_model = Mock()
        target = types.SimpleNamespace(_guard_write=Mock(), create_folder=Mock())
        manifest = model.copy_prefix_to_model("source/", target, "target/")
        return model, target, manifest

    def test_a_slash_key_with_bytes_is_copied_not_recreated_empty(self):
        model, target, manifest = self._copy(
            [("source/", 0), ("source/data/", 2048), ("source/a.txt", 3)])
        target.create_folder.assert_called_once_with("target/", log_fn=None)
        copied = [(c.args[0], c.args[2])
                  for c in model.copy_to_model.call_args_list]
        self.assertEqual(copied, [("source/data/", "target/data/"),
                                  ("source/a.txt", "target/a.txt")])
        self.assertEqual(manifest,
                         ["source/", "source/data/", "source/a.txt"])

    def test_an_empty_marker_is_still_a_placeholder(self):
        for size in (0, None):
            with self.subTest(size=size):
                model, target, manifest = self._copy([("source/sub/", size)])
                target.create_folder.assert_called_once_with(
                    "target/sub/", log_fn=None)
                model.copy_to_model.assert_not_called()
                self.assertEqual(manifest, ["source/sub/"])

    def test_a_failed_copy_of_it_leaves_it_out_of_the_manifest(self):
        model = make_model(bucket="bucket")
        model.get_keys = Mock(return_value=[("source/data/", 9)])
        model.copy_to_model = Mock(side_effect=RuntimeError("refused"))
        target = types.SimpleNamespace(_guard_write=Mock(), create_folder=Mock())
        with self.assertRaises(RuntimeError):
            model.copy_prefix_to_model("source/", target, "target/")
        target.create_folder.assert_not_called()
