import importlib.util
import tempfile
import unittest
import zipfile
from pathlib import Path
from unittest.mock import patch
from subprocess import CompletedProcess
spec=importlib.util.spec_from_file_location('launcher',Path(__file__).with_name('run_etl15_16_cluster.py'))
m=importlib.util.module_from_spec(spec)
spec.loader.exec_module(m)
class Guards(unittest.TestCase):
    def yarn(self, text, rc=0):
        return patch.object(m.subprocess,'run',return_value=CompletedProcess([],rc,text,'error' if rc else ''))
    def test_no_jobs(self):
        with self.yarn('Total number of applications (application-types: [], states: [ACCEPTED, RUNNING] and tags: []):0\n'):
            m.check_yarn()
    def test_thrift_only(self):
        with self.yarn('Total number of applications:1\napplication_123_0001 Thrift JDBC/ODBC Server SPARK clickflow root.default RUNNING\n'):
            m.check_yarn()
    def test_tv3_running_blocked(self):
        with self.yarn('Total number of applications:1\napplication_123_0001 clickflow-ana12 SPARK clickflow root.default RUNNING\n'):
            with self.assertRaises(SystemExit):m.check_yarn()
    def test_queued_blocked(self):
        with self.yarn('Total number of applications:1\napplication_123_0002 TV4-Feature SPARK clickflow root.default ACCEPTED\n'):
            with self.assertRaises(SystemExit):m.check_yarn()
    def test_bad_output_blocked(self):
        with self.yarn('broken'):
            with self.assertRaises(SystemExit):m.check_yarn()
    def test_error_blocked(self):
        with self.yarn('',1):
            with self.assertRaises(SystemExit):m.check_yarn()
    def test_bundle(self):
        with tempfile.TemporaryDirectory() as d:
            root=Path(d);(root/'common').mkdir();(root/'common/test.py').write_text('x=1')
            (root/'common/secret.txt').write_text('not included')
            z=root/'test.zip';m.bundle(root,z)
            with zipfile.ZipFile(z) as f:
                self.assertIn('common/test.py',f.namelist())
                self.assertNotIn('common/secret.txt',f.namelist())
if __name__=='__main__':unittest.main()
