"""Small CPU fixtures for time cutoffs and station-major inference indexing."""

from importlib.util import find_spec
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest

from demo.weather_inference import WeatherEngine, WeatherError, known_input

HAS_ML = all(find_spec(name) for name in ("numpy", "pandas", "torch"))


@unittest.skipUnless(HAS_ML, "requires the local ML Python environment")
class WeatherInferenceTest(unittest.TestCase):
    def test_two_sided_fill_ends_at_issue(self):
        import numpy as np

        raw = np.array([[4, 9], [6, 12], [8, 15], [10, 17]], dtype=np.float32)
        mask = np.array([[1, 0], [0, 0], [1, 0], [0, 0]], dtype=np.float32)
        values, removed = known_input(raw, mask)
        np.testing.assert_array_equal(values, [[4, 0], [6, 0], [8, 0], [0, 0]])
        self.assertEqual(removed, 5)
        self.assertEqual(raw[-1, 0], 10)

    def test_shapes_inverse_scaling_and_separate_verification(self):
        import numpy as np
        import pandas as pd
        import torch

        # A deterministic test module copies the last 16 inputs. No test model is served by the app.
        class Probe(torch.nn.Module):
            def forward(self, x):
                return x[:, -16:, :]

        with TemporaryDirectory() as temp:
            folder = Path(temp)
            exported = folder / "model.ts"
            torch.jit.trace(Probe(), torch.zeros(1, 96, 4)).save(str(exported))
            engine = WeatherEngine(folder, folder, folder)
            engine.meta = {"stations": ["S1", "S2"], "git_commit": "fixture"}
            ts = pd.date_range("2024-01-01", periods=160, freq="3h")
            values = np.tile([1, 2, 3, 4], (160, 1)).astype(np.float32)
            mask = np.ones_like(values)
            mask[110:112, 2] = 0
            engine.arrays = SimpleNamespace(values=values, mask=mask, ts=ts, stations=["S1", "S2"],
                                            channels=["temperature", "pressure"], mean=np.array([100, 50, 20, 20], dtype=np.float32),
                                            std=np.full(4, 2, dtype=np.float32),
                                            splits={"test": ("2024-01-13 00:00", "2024-01-20 21:00")})
            engine.catalog = ({("A", 16): (exported, {"n_channels": 2}, "probe-a"),
                               ("P-V5", 16): (exported, {"n_channels": 4}, "probe-p")}, [])
            request = {"station": "S2", "gridAt": "2024-01-14T18:00:00Z", "horizon": 16, "models": ["A", "P-V5"]}
            first = engine.forecast(request)
            self.assertNotIn("actual", first)
            self.assertNotIn("network", first)
            network = engine.forecast({**request, "includeNetwork": True})
            self.assertNotIn("network", network["predictions"][0])
            self.assertEqual(network["predictions"][1]["points"], first["predictions"][1]["points"])
            self.assertEqual(network["predictions"][1]["network"][-1], [[102, 54], [20, 28]])
            self.assertEqual(network["network"]["stations"], ["S1", "S2"])
            self.assertEqual(network["network"]["channels"], ["temperature", "pressure"])
            self.assertEqual(len(network["network"]["history"]), 12)
            self.assertEqual(network["network"]["history"][-1]["at"], request["gridAt"])
            self.assertEqual(network["network"]["history"][-1]["values"], [[102, 54], [None, 28]])
            self.assertEqual(network["network"]["lastObserved"][1][0], "2024-01-14T15:00:00Z")
            self.assertEqual(first["gridAt"], request["gridAt"])
            self.assertEqual(first["issued"], "2024-01-14T18:30:00Z")
            self.assertEqual(first["history"][-1]["at"], request["gridAt"])
            self.assertIsNone(first["history"][-1]["values"]["temperature"])
            self.assertEqual(first["predictions"][0]["inputShape"], [1, 96, 2])
            self.assertEqual(first["predictions"][1]["inputShape"], [1, 96, 4])
            self.assertEqual(first["predictions"][1]["outputShape"], [1, 16, 4])
            self.assertEqual(first["predictions"][1]["points"][-1]["values"], {"temperature": 20, "pressure": 28})
            self.assertEqual(first["predictions"][1]["points"][0]["at"], "2024-01-14T21:00:00Z")
            values[111:] = 500
            second = engine.forecast(request)
            self.assertEqual(first["predictions"][1]["points"], second["predictions"][1]["points"])
            observations = engine.observations(request)["actual"]
            self.assertIsNone(observations[0]["values"]["temperature"])
            self.assertEqual(observations[1]["values"]["temperature"], 1020)
            with self.assertRaises(WeatherError):
                engine.forecast({**request, "gridAt": "2024-01-14T19:00:00Z"})


if __name__ == "__main__":
    unittest.main()
