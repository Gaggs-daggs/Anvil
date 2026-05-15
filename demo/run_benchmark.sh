#!/bin/bash
cd "$(dirname "$0")/../../Anvil-P-E/bench-p02-context"
PYTHONPATH=. python self_check.py --adapter adapters.anvil:Engine
