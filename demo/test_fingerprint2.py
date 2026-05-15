import sys
import os
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '../../Anvil-P-E/bench-p02-context/')))
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '../')))

from harness import run
from generator import GenConfig, generate
from engine.ingestion.normalizer import EventNormalizer

norm = EventNormalizer(None)
print("trigger", norm._extract_service_from_trigger("alert:svc-04/latency_p99_ms>3000"))
