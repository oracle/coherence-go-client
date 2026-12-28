# Copyright (c) 2026 Oracle and/or its affiliates.
# Licensed under the Universal Permissive License v 1.0 as shown at
# https://oss.oracle.com/licenses/upl.

"""Offline checks for the narrow oracle/coherence#244 exception."""

import hashlib
import tempfile
import unittest
import zipfile
from pathlib import Path
from unittest.mock import Mock, patch

import transfer


class TransferTest(unittest.TestCase):
    def test_core_identity(self):
        with tempfile.TemporaryDirectory() as temp:
            core = Path(temp, "core file.jar")
            with zipfile.ZipFile(core, "w") as jar:
                jar.writestr(transfer.CONTROL, b"example")
            digest = hashlib.sha256(b"example").hexdigest()
            first, second = Mock(), Mock()
            members = first, second
            first.request.return_value = second.request.return_value = f"{digest} {core}"
            self.assertEqual(transfer.transfer_policy(core, members, False), (digest, True))

            other = Path(temp, "other.jar")
            other.write_bytes(core.read_bytes())
            with patch.object(transfer, "AFFECTED", {digest}):
                self.assertEqual(transfer.transfer_policy(core, members, False), (digest, False))
                self.assertEqual(transfer.transfer_policy(core, members, True), (digest, True))
                for member in members:
                    for reply in (f"wrong {core}", f"{digest} {other}"):
                        member.request.return_value = reply
                        with self.assertRaisesRegex(RuntimeError, "unexpected TransferControl"):
                            transfer.transfer_policy(core, members, False)
                    member.request.return_value = f"{digest} {core}"

    def test_only_known_original_owner_scans(self):
        def verify(history, strict=False, new="complete", local="k00 k03"):
            first, second = Mock(), Mock()
            first.request.side_effect = ["partial", local]
            second.request.side_effect = [new, "k01 k02"]
            return transfer.verify_index((first, second), "java-transfer-json-" + history, "1001", strict)

        for history in ("removed", "read"):
            self.assertEqual(verify(history), "partial")
            with self.assertRaisesRegex(RuntimeError, "original member"):
                verify(history, strict=True)
            with self.assertRaisesRegex(RuntimeError, "new member"):
                verify(history, new="partial")
            with self.assertRaisesRegex(RuntimeError, "primary keys"):
                verify(history, local="k00 k02")
        for history in ("retained", "writes"):
            with self.assertRaisesRegex(RuntimeError, "original member"):
                verify(history)

    def test_ownership_change_restarts_settlement(self):
        members = Mock(), Mock()
        with patch.object(transfer, "time") as clock, patch.object(transfer, "agreement") as sample:
            clock.monotonic.side_effect = lambda: clock.sleep.call_count / 10
            sample.side_effect = lambda *_: "initial" if clock.sleep.call_count < 8 else "moved"
            self.assertEqual(transfer.wait_for_balance(members), "moved")
            self.assertGreaterEqual(clock.sleep.call_count, 18)


if __name__ == "__main__":
    unittest.main()
