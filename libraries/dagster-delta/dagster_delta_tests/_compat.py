"""Helpers that keep the tests working across all supported deltalake versions."""

import inspect
from typing import Any

from deltalake import DeltaTable

# deltalake>=1.7 adds `engine` to `to_pyarrow_table` (and warns about the default); older versions
# only have the DataFusion-backed default.
TO_PYARROW_KWARGS: dict[str, Any] = (
    {"engine": "datafusion"}
    if "engine" in inspect.signature(DeltaTable.to_pyarrow_table).parameters
    else {}
)
