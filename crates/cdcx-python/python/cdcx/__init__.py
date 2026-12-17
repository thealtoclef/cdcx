"""Bounded change data capture readers that yield Arrow record batches.

Events are logged on the `logging` logger `cdcx.<engine>` of each engine; the application configures handlers.
"""

from __future__ import annotations

import logging

from cdcx._cdcx import CdcxError, __version__

# a library adds no handler of its own; without one from the application, its records go nowhere
logging.getLogger("cdcx").addHandler(logging.NullHandler())

__all__ = ["CdcxError", "__version__"]
