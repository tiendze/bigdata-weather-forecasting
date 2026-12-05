"""Compatibility entry point for bdwf.experiments.model_analysis.weather_compare."""

import sys
from pathlib import Path

if __name__ == "__main__" and not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from bdwf.experiments.model_analysis import weather_compare as _implementation

if __name__ == "__main__":
    _implementation.main()
else:
    # Both import paths share the same module state.
    sys.modules[__name__] = _implementation
