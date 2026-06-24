# Compatibility wrapper for tests. The runnable CLI remains in data-generator/generator.py.
import importlib.util
import sys
from pathlib import Path

_module_path = Path(__file__).resolve().parents[1] / "data-generator" / "generator.py"
_spec = importlib.util.spec_from_file_location("urbanflow_generator", _module_path)
_module = importlib.util.module_from_spec(_spec)
assert _spec and _spec.loader
sys.modules[_spec.name] = _module
_spec.loader.exec_module(_module)

generate_events = _module.generate_events
TrafficEvent = _module.TrafficEvent
