import os
import subprocess
import sys


def test_full_package_keeps_original_create_app_identity():
    from worker_orchestrator import create_app
    from worker_orchestrator.application import create_app as original

    assert create_app is original


def test_local_connector_import_does_not_load_hosted_application():
    code = """
import sys,importlib.abc
class Deny(importlib.abc.MetaPathFinder):
 def find_spec(self,name,path=None,target=None):
  if name in {
   'worker_orchestrator.application', 'worker_orchestrator.api', 'worker_orchestrator.store'
  }:
   raise ImportError(name)
sys.meta_path.insert(0,Deny())
from worker_orchestrator.local_connector import Connector
assert 'worker_orchestrator.application' not in sys.modules
"""
    result = subprocess.run(
        [sys.executable, "-c", code], env=os.environ.copy(), capture_output=True, text=True
    )
    assert result.returncode == 0, result.stderr
