"""Optional startup heap freeze to shorten full (generation 2) collections."""

from __future__ import annotations

import gc
import os
from typing import Mapping


def freezeStartupHeap(env: Mapping[str, str] = os.environ) -> int | None:
    """Move startup objects to the permanent generation when SDN_GC_FREEZE=1.

    Returns the frozen object count, or None when disabled.
    Time O(n) in live objects, run once before traffic starts.
    """
    if env.get("SDN_GC_FREEZE") != "1":
        return None
    # Collect first so that startup garbage is not frozen for the whole run
    gc.collect()
    gc.freeze()
    return gc.get_freeze_count()
