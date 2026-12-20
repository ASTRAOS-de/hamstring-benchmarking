from datetime import datetime, timedelta, timezone
from io import StringIO
from math import isnan
from unittest import TestCase
from unittest.mock import patch

from matplotlib import pyplot as plt

from src.base.utils import ReadWriteUtils
from src.test_runner.plotting.plot_generator import (
    EnteringProcessedPerTimePlotGenerator,
    EnteringProcessedTotalPlotGenerator,
    FillLevelsComparisonPlotGenerator,
    LatencyComparisonPlotGenerator,
    PlotGenerator,
)


class PlotTimingTest(TestCase):
    def setUp(self):
        self.start = datetime(2026, 12, 19, 9, 0, 30, tzinfo=timezone.utc)
        self.metadata = {
            "start_timestamp": self.start,
            "end_timestamp": self.start + timedelta(minutes=3),
            "observed_through": self.start + timedelta(minutes=9),
        }
        with_metadata = patch.object(
            ReadWriteUtils, "get_metadata", return_value=self.metadata
        )
        with_metadata.start()
        self.addCleanup(with_metadata.stop)
        self.addCleanup(plt.close, "all")

    def test_interval_boundaries_fit_nine_minute_time_series(self):
        sample = "2026-12-19 09:08:30"
        plots = (
            (LatencyComparisonPlotGenerator, f"time,value\n{sample},1000\n"),
            (
                FillLevelsComparisonPlotGenerator,
                f"timestamp,entry_count\n{sample},100\n",
            ),
            (
                EnteringProcessedTotalPlotGenerator,
                f"timestamp,cumulative_count\n{sample},100\n",
            ),
        )
        for generator, csv in plots:
            with self.subTest(plot=generator.__name__):
                plot = generator("run", intervals_in_sec=[30] * 6)
                if isinstance(plot, LatencyComparisonPlotGenerator):
                    plot.data_rates_per_interval = [10] * 6
                with (
                    patch.object(
                        ReadWriteUtils,
                        "get_modules_to_csv_filepaths",
                        return_value={"Processed": StringIO(csv)},
                    ),
                    patch.object(PlotGenerator, "save_to_file"),
                ):
                    plot.plot()
                axis = plt.gca()
                self.assertEqual(axis.get_xlim(), (0, 9))
                self.assertEqual(axis.get_xlabel(), "Time [min]")
                self.assertIn(8, axis.lines[0].get_xdata())
                self.assertEqual(
                    [line.get_xdata()[0] for line in axis.lines[1:]],
                    [0.5, 1, 1.5, 2, 2.5, 3],
                )
                if isinstance(plot, LatencyComparisonPlotGenerator):
                    self.assertEqual(axis.texts[-1].xy[0], 3)

    def test_throughput_uses_observation_and_keeps_partial_minute_buckets(self):
        with (
            patch.object(
                ReadWriteUtils,
                "get_modules_to_csv_filepaths",
                return_value={
                    "Entering Minute": StringIO(
                        "time_bucket,count\n2026-12-19 09:00:00,42\n"
                    ),
                    "Processed Minute": StringIO(
                        "time_bucket,count\n2026-12-19 09:09:00,43\n"
                    ),
                },
            ),
            patch.object(PlotGenerator, "save_to_file"),
        ):
            EnteringProcessedPerTimePlotGenerator("run").plot(bar_width=1)
        axis = plt.gca()
        self.assertEqual(axis.get_xlim(), (0, 9))
        self.assertEqual(axis.get_xlabel(), "Minutes since start")
        entering, processed = axis.patches
        self.assertEqual(
            (entering.get_x(), entering.get_width(), entering.get_height()),
            (0, 0.5, 42),
        )
        self.assertEqual(
            (processed.get_x(), processed.get_width(), processed.get_height()),
            (8.5, 0.5, -43),
        )

    def test_older_reports_scale_to_late_samples(self):
        del self.metadata["observed_through"]
        plot = LatencyComparisonPlotGenerator("run")
        self.assertEqual(plot._elapsed_axis(0), ("s", 1, 180))
        self.assertEqual(plot._elapsed_axis(720), ("min", 60, 12))
        self.assertEqual(plot._elapsed_axis(14400), ("h", 3600, 4))

    def test_isolated_samples_are_visible_after_a_gap(self):
        samples = "2026-12-19 09:00:31,100\n2026-12-19 09:08:30,200\n"
        plots = (
            (LatencyComparisonPlotGenerator, "time,value\n"),
            (FillLevelsComparisonPlotGenerator, "timestamp,entry_count\n"),
        )
        for generator, header in plots:
            with (
                self.subTest(plot=generator.__name__),
                patch.object(
                    ReadWriteUtils,
                    "get_modules_to_csv_filepaths",
                    return_value={"Inspector": StringIO(header + samples)},
                ),
                patch.object(PlotGenerator, "save_to_file"),
            ):
                generator("run").plot()
                (line,) = plt.gca().lines
                self.assertEqual(line.get_xdata()[-1], 8)
                self.assertEqual(line.get_ydata()[-1], 200)
                self.assertTrue(isnan(line.get_ydata()[1]))

    def test_cumulative_counts_keep_late_samples_and_extend_through_observation(self):
        with (
            patch.object(
                ReadWriteUtils,
                "get_modules_to_csv_filepaths",
                return_value={
                    "Processed": StringIO(
                        "timestamp,cumulative_count\n"
                        "2026-12-19 09:00:31,1\n"
                        "2026-12-19 09:00:32,2\n"
                        "2026-12-19 09:00:33,3\n"
                        "2026-12-19 09:08:29,4\n"
                        "2026-12-19 09:08:30,5\n"
                    ),
                },
            ),
            patch.object(PlotGenerator, "save_to_file"),
        ):
            EnteringProcessedTotalPlotGenerator("run").plot(downsample_factor=1)
        axis = plt.gca()
        (line,) = axis.lines
        self.assertEqual(line.get_drawstyle(), "steps-post")
        self.assertEqual(line.get_xdata()[-2:].tolist(), [8, 9])
        self.assertEqual(line.get_ydata()[-4:].tolist(), [3, 4, 5, 5])
        self.assertEqual(axis.collections[0].get_offsets()[0][1], 4)
