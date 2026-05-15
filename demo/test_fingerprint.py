import sys
import os
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '../')))
from engine.ingestion.storage import DuckDBStorage
from engine.ingestion.event_store import EventStore
from engine.memory.fingerprint import MemoryModule
from engine.ingestion.ingestor import Ingestor

storage = DuckDBStorage(":memory:")
ingestor = Ingestor(storage)
memory = MemoryModule(storage, ingestor.get_event_store())

print(memory)
