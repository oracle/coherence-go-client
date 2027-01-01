#!/usr/bin/env python3
# Copyright (c) 2027 Oracle and/or its affiliates.
# Licensed under the Universal Permissive License v 1.0 as shown at
# https://oss.oracle.com/licenses/upl.

"""Offline packaging checks; no JVMs or sockets."""

from pathlib import Path
import tempfile
import unittest
from xml.etree import ElementTree as ET

import json_evolution as runner


class ConfigurationTest(unittest.TestCase):
    def config(self, root, extra=""):
        path = root / "grpc/client/interop/conversion/pof-config.xml"
        path.parent.mkdir(parents=True)
        path.write_text('<pof-config xmlns="http://xmlns.oracle.com/coherence/coherence-pof-config">'
                        '<user-type-list><include>coherence-pof-config.xml</include>'
                        '<user-type><type-id>10002</type-id><class-name>Account</class-name></user-type>'
                        + extra + '</user-type-list></pof-config>')
        return path

    def test_exact_registration_preserves_existing_mapping(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            path = self.config(root)
            runner.configure(root)
            values = [node.text for node in ET.parse(path).findall(".//{*}type-id")]
            self.assertEqual(values, ["10002", "10011"])
            self.assertIn('<pof-config xmlns="http://xmlns.oracle.com/coherence/coherence-pof-config"', path.read_text())
            self.assertIn("<user-type-list>", path.read_text())
            self.assertNotIn("ns0:", path.read_text())
            self.assertEqual((root / "META-INF/type-aliases.properties").read_text().strip(),
                             runner.ALIAS + "=" + runner.RECORD)
            with self.assertRaisesRegex(ValueError, "collision"):
                runner.configure(root)

    def test_pof_id_collision_fails_before_resources_change(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            path = self.config(root, '<user-type><type-id>10011</type-id><class-name>Other</class-name></user-type>')
            before = path.read_bytes()
            with self.assertRaisesRegex(ValueError, "collision"):
                runner.configure(root)
            self.assertEqual(path.read_bytes(), before)
            self.assertFalse((root / "META-INF").exists())

    def test_alias_collision_fails_before_resources_change(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            path = self.config(root)
            aliases = root / "META-INF/type-aliases.properties"
            aliases.parent.mkdir()
            aliases.write_text(runner.ALIAS + "=Other\n")
            before = path.read_bytes()
            with self.assertRaisesRegex(ValueError, "collision"):
                runner.configure(root)
            self.assertEqual(path.read_bytes(), before)

    def test_peer_fixture_is_exact(self):
        self.assertEqual(runner.sha(runner.HERE / "JsonEvolutionFixtures.java"), runner.FIXTURE_SHA256)


if __name__ == "__main__":
    unittest.main()
