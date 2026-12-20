import datetime
from abc import abstractmethod
from typing import Optional

import numpy as np
import pandas as pd
from matplotlib import pyplot as plt, ticker

from src.base.logging_config import get_logger
from src.base.utils import ReadWriteUtils
from src.test_runner.backlog import LAG, STAGE_LABELS
from src.test_runner.plotting.colors import Colors

LOGGER = get_logger("test_runner.plotting.plot_generator")
TELEMETRY_GAP_SECONDS = 2
THROUGHPUT_LABELS = {"Entering": "Received", "Processed": "First terminal"}


class PlotGenerator:
    """Plots given data and combines it into figures."""

    def __init__(self, plot_name: str, test_identifier: str):
        """Initializes the plot generator.

        Args:
            plot_name (str): Name of the plot.
            test_identifier (str): Identifier of the test run.
        """
        self.plot_name = plot_name
        self.test_identifier = test_identifier
        self.metadata = ReadWriteUtils.get_metadata(test_identifier)

        self.default_fig_size = (10, 5)

    @abstractmethod
    def plot(self, *args, **kwargs):
        raise NotImplementedError

    def save_to_file(self):
        """Saves the current figure to a file."""
        output_filepath = ReadWriteUtils.get_plot_output_filepath(
            self.plot_name, self.test_identifier
        )
        output_filepath.parent.mkdir(parents=True, exist_ok=True)

        plt.savefig(output_filepath, dpi=300, bbox_inches="tight")
        plt.close()
        LOGGER.info(f"File saved at {output_filepath}")

    def _get_start_time(self) -> datetime.datetime:
        """Retrieves the start time of the test from metadata.

        Returns:
            datetime.datetime: The start timestamp.
        """
        return self.metadata["start_timestamp"]

    def _elapsed_seconds(self, latest_sample: float = 0.0) -> float:
        observed_through = self.metadata.get("observed_through")
        if observed_through is not None:
            duration = (observed_through - self._get_start_time()).total_seconds()
        else:
            end_time = self.metadata.get("end_timestamp")
            sent_for = (
                (end_time - self._get_start_time()).total_seconds() if end_time else 0
            )
            duration = max(sent_for, latest_sample)
        return duration if duration > 0 else 1.0

    @staticmethod
    def _set_elapsed_axis(limit: float, tick_interval: Optional[int] = None):
        axis = plt.gca()
        axis.set_xlim(0, limit)
        locator = (
            ticker.MaxNLocator(nbins=7)
            if tick_interval is None
            else ticker.MultipleLocator(tick_interval)
        )
        axis.xaxis.set_major_locator(locator)

    def _set_up_initial_figure(self, fig_size: Optional[tuple[float, float]]):
        """Sets up the initial matplotlib figure.

        Args:
            fig_size (Optional[tuple[float, float]]): Tuple of (width, height) for the figure.
                                                      If None, uses default size.
        """
        if fig_size is None:
            fig_size = self.default_fig_size

        fig_width = fig_size[0]
        fig_height = fig_size[1]

        plt.figure(figsize=(fig_width, fig_height))

    @staticmethod
    def _determine_time_unit(max_value: float, input_unit: str) -> tuple[str, int]:
        """Determines the best time unit (us, ms, s, min, h, d) for a given value.

        Args:
            max_value (float): The maximum value to scale against.
            input_unit (str): The unit of the input value.

        Returns:
            tuple[str, int]: The unit string and the number of microseconds per unit.
        """
        max_value_in_seconds = datetime.timedelta(
            **{input_unit: float(max_value)}
        ).total_seconds()
        max_value_in_microseconds = max_value_in_seconds * (10**6)

        units = [
            ("us", 1),
            ("ms", 10**3),
            ("s", 10**6),
            ("min", 60 * (10**6)),
            ("h", 60 * 60 * (10**6)),
            ("d", 24 * 60 * 60 * (10**6)),
        ]
        thresholds = [
            1.3 * (10**3),  # ms for over 1.3 ms
            1.3 * (10**6),  # s for over 1.3 s
            5 * 60 * (10**6),  # min for over 5 min
            3 * 60 * 60 * (10**6),  # h for over 3 h
            3 * 24 * 60 * 60 * (10**6),  # d for over 3 d
            float("inf"),  # d for everything above
        ]

        for (unit, factor), threshold in zip(units, thresholds):
            if max_value_in_microseconds < threshold:
                return unit, factor


class GraphPlotGenerator(PlotGenerator):

    def _elapsed_axis(self, latest_sample: float) -> tuple[str, float, float]:
        duration = self._elapsed_seconds(latest_sample)
        unit, microseconds_per_unit = self._determine_time_unit(duration, "seconds")
        seconds_per_unit = microseconds_per_unit / 1_000_000
        return unit, seconds_per_unit, duration / seconds_per_unit

    @staticmethod
    def _add_interval_lines(
        intervals_in_sec: Optional[list[int]], seconds_per_unit: float
    ):
        """Mark workload interval boundaries on the scaled elapsed-time axis."""
        for seconds in np.cumsum(intervals_in_sec or []):
            plt.axvline(
                seconds / seconds_per_unit, color="gray", linestyle="--", linewidth=1
            )

    @staticmethod
    def _break_at_gaps(
        elapsed: pd.Series, values: pd.Series, seconds_per_unit: float
    ) -> tuple[np.ndarray, np.ndarray]:
        gaps = np.flatnonzero(elapsed.diff() > TELEMETRY_GAP_SECONDS)
        return (
            np.insert(elapsed.to_numpy(dtype=float) / seconds_per_unit, gaps, np.nan),
            np.insert(values.to_numpy(dtype=float), gaps, np.nan),
        )

    @staticmethod
    @abstractmethod
    def _get_x_label() -> str:
        """Returns the label for the x-axis.

        Returns:
            str: The label string.
        """
        raise NotImplementedError

    @staticmethod
    @abstractmethod
    def _get_y_label() -> str:
        """Returns the label for the y-axis.

        Returns:
            str: The label string.
        """
        raise NotImplementedError


class LatencyComparisonPlotGenerator(GraphPlotGenerator):

    def __init__(
        self,
        test_identifier: str,
        intervals_in_sec: Optional[list[int]] = None,
        data_rates_per_interval: Optional[list[int]] = None,
    ):
        plot_name = "latency_comparison"
        super().__init__(plot_name=plot_name, test_identifier=test_identifier)

        self.intervals_in_sec = intervals_in_sec
        self.data_rates_per_interval = data_rates_per_interval

        self.default_fig_size = (12.5, 4.5)

    def plot(
        self,
        fig_size: tuple[float, float] = None,
        median_smooth: bool = True,
        y_input_unit: str = "microseconds",
        color_start_index: int = 0,
    ):
        """Creates a figure and plots the given latency data as graphs.

        All graphs are plotted into the same figure, which is then stored as a file.

        Args:
            fig_size (tuple[float, float]): Size of the figure. Default is None.
            median_smooth (bool): True if the data should be smoothed. Default: True.
            y_input_unit (str): Unit of the data given as input. Default: "microseconds".
            color_start_index (int): First index of the color palette to be used. Default: 0.
        """
        self._set_up_initial_figure(fig_size)
        start_time = self._get_start_time()

        total_max_time = 0  # seconds
        total_max_value = 0

        dataframes = {}
        modules_to_csv_paths = ReadWriteUtils.get_modules_to_csv_filepaths(
            self.plot_name, self.test_identifier
        )

        for name, file in modules_to_csv_paths.items():
            df = pd.read_csv(file, parse_dates=["time"]).sort_values(by="time")

            if df.empty:
                continue  # skip empty datafiles

            df["time"] = (
                df["time"] - start_time.replace(tzinfo=None)
            ).dt.total_seconds()

            if median_smooth:
                window_size = max(1, len(df) // 100)
                df["value"] = (
                    df["value"]
                    .rolling(window=window_size, center=True, min_periods=1)
                    .median()
                )

            dataframes[name] = df

            df_max_time = df["time"].max()
            if df_max_time > total_max_time:
                total_max_time = df_max_time

            df_max_value = df["value"].max()
            if df_max_value > total_max_value:
                total_max_value = df_max_value

        x_unit, seconds_per_unit, limit = self._elapsed_axis(total_max_time)
        y_unit, y_scale = self._determine_time_unit(total_max_value, y_input_unit)

        for name, df in dataframes.items():
            self.__plot_core(
                name, df, seconds_per_unit, y_scale, Colors().get_color(name)
            )

        self._set_elapsed_axis(limit)
        self._add_interval_lines(self.intervals_in_sec, seconds_per_unit)
        self._add_interval_markings(seconds_per_unit)

        self._activate_grid()
        self._set_labels(x_unit, y_unit, median_smooth)

        if len(modules_to_csv_paths) > 1:
            plt.legend()

        self.save_to_file()

    def __plot_core(
        self, name: str, df: pd.DataFrame, seconds_per_unit: float, y_scale: int, color
    ):
        elapsed, latency = self._break_at_gaps(
            df["time"], df["value"], seconds_per_unit
        )
        plt.yscale("log")
        plt.plot(
            elapsed,
            latency / y_scale,
            marker="o",
            markersize=1,
            label=name,
            color=color,
        )

    @staticmethod
    def _get_x_label():
        return "Time"

    @staticmethod
    def _get_y_label():
        return "Latency"

    def _set_labels(self, x_unit: str, y_unit: str, median_smooth: bool):
        plt.xlabel(f"{self._get_x_label()} [{x_unit}]", labelpad=10)
        plt.ylabel(
            f"{self._get_y_label()} [{y_unit}]"
            + (" (median-smoothed)" if median_smooth else "")
        )

    @staticmethod
    def _activate_grid():
        plt.grid(color="lightgray")

    def _add_interval_markings(self, seconds_per_unit: float):
        if (
            self.intervals_in_sec is not None
            and self.data_rates_per_interval is not None
            and len(self.intervals_in_sec) == len(self.data_rates_per_interval)
        ):
            axis = plt.gca()
            limit = axis.get_xlim()[1]
            width_points = axis.get_position().width * axis.figure.get_figwidth() * 72
            font_size = 7
            minimum_gap = (font_size + 2) * limit / width_points
            next_label = 0
            starts = np.cumsum([0, *self.intervals_in_sec]) / seconds_per_unit
            for rate, start in zip([*self.data_rates_per_interval, 0], starts):
                if not next_label <= start <= limit:
                    continue
                axis.annotate(
                    f"{rate:g}/s",
                    xy=(start, 1),
                    xycoords=("data", "axes fraction"),
                    xytext=(0, 3),
                    textcoords="offset points",
                    ha="left",
                    va="center",
                    rotation=90,
                    rotation_mode="anchor",
                    fontsize=font_size,
                    color="gray",
                )
                next_label = start + minimum_gap


class FillLevelsComparisonPlotGenerator(GraphPlotGenerator):

    def __init__(
        self,
        test_identifier: str,
        intervals_in_sec: Optional[list[int]] = None,
    ):
        plot_name = "fill_levels_comparison"
        super().__init__(plot_name=plot_name, test_identifier=test_identifier)

        self.intervals_in_sec = intervals_in_sec

        self.default_fig_size = (8.35, 4.3)

    def plot(
        self,
        fig_size: tuple[float, float] = None,
        median_smooth: bool = True,
        color_start_index: int = 0,
    ):
        """Creates a figure and plots the given fill level data as graphs.

        All graphs are plotted into the same figure, which is then stored as a file.

        Args:
            fig_size (tuple[float, float]): Size of the figure. Default is None.
            median_smooth (bool): True if the data should be smoothed. Default: True.
            color_start_index (int): First index of the color palette to be used. Default: 0.
        """
        self._set_up_initial_figure(fig_size)
        start_time = self._get_start_time()

        total_max_time = 0  # seconds
        total_max_value = 0

        dataframes = {}
        modules_to_csv_paths = ReadWriteUtils.get_modules_to_csv_filepaths(
            self.plot_name, self.test_identifier
        )

        for name, file in modules_to_csv_paths.items():
            df = pd.read_csv(file, parse_dates=["timestamp"]).sort_values(
                by="timestamp"
            )

            if df.empty:
                continue  # skip empty datafiles

            df["timestamp"] = (
                df["timestamp"] - start_time.replace(tzinfo=None)
            ).dt.total_seconds()

            if median_smooth:
                window_size = max(1, len(df) // 100)
                df["entry_count"] = (
                    df["entry_count"]
                    .rolling(window=window_size, center=True, min_periods=1)
                    .median()
                )

            dataframes[name] = df

            df_max_time = df["timestamp"].max()
            if df_max_time > total_max_time:
                total_max_time = df_max_time

            df_max_value = df["entry_count"].max()
            if df_max_value > total_max_value:
                total_max_value = df_max_value

        x_unit, seconds_per_unit, limit = self._elapsed_axis(total_max_time)

        for name, df in dataframes.items():
            self.__plot_core(name, df, seconds_per_unit, Colors().get_color(name))

        self._set_elapsed_axis(limit)
        self._add_interval_lines(self.intervals_in_sec, seconds_per_unit)

        self._activate_grid()
        self._set_labels(x_unit, median_smooth)

        if len(modules_to_csv_paths) > 1:
            plt.legend()

        self.save_to_file()

    def __plot_core(self, name: str, df: pd.DataFrame, seconds_per_unit: float, color):
        elapsed, fill_level = self._break_at_gaps(
            df["timestamp"], df["entry_count"], seconds_per_unit
        )
        plt.yscale("log")
        plt.plot(
            elapsed,
            fill_level,
            marker="o",
            markersize=1,
            label=name,
            color=color,
        )

    @staticmethod
    def _get_x_label():
        return "Time"

    @staticmethod
    def _get_y_label():
        return "Fill Level"

    def _set_labels(self, x_unit: str, median_smooth: bool):
        plt.xlabel(f"{self._get_x_label()} [{x_unit}]", labelpad=10)
        plt.ylabel(
            f"{self._get_y_label()}" + (" (median-smoothed)" if median_smooth else "")
        )

    @staticmethod
    def _activate_grid():
        plt.grid(color="lightgray")


class EnteringProcessedTotalPlotGenerator(GraphPlotGenerator):

    def __init__(
        self,
        test_identifier: str,
        intervals_in_sec: Optional[list[int]] = None,
    ):
        plot_name = "entering_processed_total"
        super().__init__(plot_name=plot_name, test_identifier=test_identifier)

        self.intervals_in_sec = intervals_in_sec

        self.default_fig_size = (8.35, 4.8)

    def plot(
        self,
        fig_size: tuple[float, float] = None,
        color_start_index: int = 0,
        downsample_factor: int = 500,
    ):
        """Creates a figure and plots the entering and processed log lines data.

        All graphs are plotted into the same figure, which is then stored as a file.

        Args:
            fig_size (tuple[float, float]): Size of the figure. Default is None.
            color_start_index (int): First index of the color palette to be used. Default: 0.
            downsample_factor (int): Factor for downsampling data points. Default: 500.
        """
        self._set_up_initial_figure(fig_size)
        start_time = self._get_start_time()

        modules_to_csv_paths = ReadWriteUtils.get_modules_to_csv_filepaths(
            self.plot_name, self.test_identifier
        )

        # 1. Determine total max time to choose unit
        total_max_time = 0
        dataframes = {}

        for name, file in modules_to_csv_paths.items():
            df = pd.read_csv(file)

            if df.empty:
                continue  # skip empty datafiles

            if "timestamp_in" in df.columns:
                timestamp_col = (
                    "timestamp_in"  # entering_total.csv contains "timestamp_in" column
                )
            elif "timestamp" in df.columns:
                timestamp_col = (
                    "timestamp"  # processed_total.csv contains "timestamp" column
                )
            else:
                LOGGER.warning(f"No valid timestamp column found in {file}")
                continue

            df[timestamp_col] = pd.to_datetime(df[timestamp_col])
            df = df.sort_values(by=timestamp_col)
            df["time"] = (
                df[timestamp_col] - start_time.replace(tzinfo=None)
            ).dt.total_seconds()

            dataframes[name] = df

            max_time = df["time"].max()
            if max_time > total_max_time:
                total_max_time = max_time

        x_unit, seconds_per_unit, limit = self._elapsed_axis(total_max_time)

        # 2. Plot
        for name, df in dataframes.items():
            self.__plot_core(
                name,
                df,
                downsample_factor,
                Colors().get_color(name),
                seconds_per_unit,
                limit,
            )

        self._set_elapsed_axis(limit)
        self._add_interval_lines(self.intervals_in_sec, seconds_per_unit)

        self._activate_grid()
        self._set_labels(x_unit)

        plt.legend()

        self.save_to_file()

    def __plot_core(
        self,
        name: str,
        df: pd.DataFrame,
        downsample_factor: int,
        color,
        seconds_per_unit: float,
        limit: float,
    ):
        elapsed = df["time"].to_numpy() / seconds_per_unit
        counts = df["cumulative_count"].to_numpy()
        stride = max(1, len(df) // downsample_factor)
        gaps = np.flatnonzero(df["time"].diff() > TELEMETRY_GAP_SECONDS)
        # Keep both ends of a quiet period and the final event even when downsampling.
        samples = np.unique(
            np.r_[np.arange(0, len(df), stride), gaps - 1, gaps, len(df) - 1]
        )
        plt.step(
            np.r_[min(0, elapsed[0]), elapsed[samples], max(limit, elapsed[-1])],
            np.r_[0, counts[samples], counts[-1]],
            where="post",
            label=THROUGHPUT_LABELS.get(name, name),
            color=color,
        )
        if gaps.size:
            plt.scatter(elapsed[gaps], counts[gaps], s=7, color=color, zorder=3)

    @staticmethod
    def _get_x_label():
        return "Time"

    @staticmethod
    def _get_y_label():
        return "Accumulated number of log lines"

    def _set_labels(self, x_unit: str):
        plt.xlabel(f"{self._get_x_label()} [{x_unit}]", labelpad=10)
        plt.ylabel(self._get_y_label())

    @staticmethod
    def _activate_grid():
        plt.grid(color="lightgray")


class EnteringProcessedPerTimePlotGenerator(PlotGenerator):

    def __init__(
        self,
        test_identifier: str,
        intervals_in_sec: Optional[list[int]] = None,
            min_minutes_for_minute_buckets: float = 5,
            min_hours_for_hour_buckets: float = 2,
    ):
        """Initialize the plot generator with adaptive time bucket support.

        Args:
            test_identifier (str): Test identifier for the plot.
            intervals_in_sec (Optional[list[int]]): Optional list of intervals in seconds.
            min_minutes_for_minute_buckets (float): Minimum duration in minutes to use minute buckets. Default: 5.
            min_hours_for_hour_buckets (float): Minimum duration in hours to use hour buckets. Default: 2.
        """
        plot_name = "entering_processed_per_time"
        super().__init__(plot_name=plot_name, test_identifier=test_identifier)

        self.intervals_in_sec = intervals_in_sec
        self.min_minutes_for_minute_buckets = min_minutes_for_minute_buckets
        self.min_hours_for_hour_buckets = min_hours_for_hour_buckets

        self.default_fig_size = (8.35, 4.8)

    def plot(
        self,
        fig_size: tuple[float, float] = None,
        bar_width: float = 0.7,
            x_major_locator: Optional[int] = None,
        y_major_locator: int = 2500,
    ):
        """Creates a bar chart showing entering and processed log lines per time bucket.

        Time bucket size is determined adaptively based on data duration.
        Processed data is displayed as negative bars for mirror effect.

        Args:
            fig_size (tuple[float, float]): Size of the figure. Default is None.
            bar_width (float): Width of the bars. Default: 0.7.
            x_major_locator (Optional[int]): Major tick interval for x-axis. Auto-determined if None.
            y_major_locator (int): Major tick interval for y-axis. Default: 2500.
        """
        self._set_up_initial_figure(fig_size)
        start_time = self._get_start_time()

        modules_to_csv_paths = ReadWriteUtils.get_modules_to_csv_filepaths(
            self.plot_name, self.test_identifier
        )

        latest_sample = 0.0
        if self.metadata.get("observed_through") is None:
            for name in ("Entering Second", "Processed Second"):
                file = modules_to_csv_paths.get(name)
                if not file:
                    continue
                df = pd.read_csv(file)
                if not df.empty:
                    time_col = self._get_time_column_name(df, file)
                    last_bucket = pd.to_datetime(df[time_col]).max()
                    elapsed = (
                        last_bucket - start_time.replace(tzinfo=None)
                    ).total_seconds()
                    latest_sample = max(latest_sample, elapsed + 1)

        duration_seconds = self._elapsed_seconds(latest_sample)
        bucket_unit = self._determine_bucket_unit(duration_seconds)
        seconds_per_bucket = {"second": 1, "minute": 60, "hour": 3600}[bucket_unit]
        limit = duration_seconds / seconds_per_bucket
        self._set_elapsed_axis(limit, x_major_locator)

        for name, sign in (("Entering", 1), ("Processed", -1)):
            file = modules_to_csv_paths.get(f"{name} {bucket_unit.title()}")
            if not file:
                LOGGER.warning(f"File for {name} not found in configuration.")
                continue

            df = pd.read_csv(file)
            if df.empty:
                continue  # skip empty datafiles

            time_col = self._get_time_column_name(df, file)
            elapsed = pd.to_datetime(df[time_col]) - start_time.replace(tzinfo=None)
            bucket_start = elapsed.dt.total_seconds() / seconds_per_bucket
            # The first and last wall-clock buckets may straddle the observed window.
            left = bucket_start.clip(lower=0)
            width = (bucket_start + 1).clip(upper=limit) - left
            visible = width > 0
            if visible.any():
                count_col = self._get_count_column_name(df, file)
                plt.bar(
                    left[visible],
                    sign * df.loc[visible, count_col],
                    width=width[visible] * bar_width,
                    align="edge",
                    label=THROUGHPUT_LABELS[name],
                )

        plt.gca().yaxis.set_major_locator(ticker.MultipleLocator(y_major_locator))
        self._set_labels(bucket_unit)

        if plt.gca().containers:
            plt.legend()
        else:
            plt.gca().text(
                0.5,
                0.5,
                "No inputs observed",
                ha="center",
                transform=plt.gca().transAxes,
            )
        self._activate_grid()

        self.save_to_file()

    @staticmethod
    def _get_x_label(bucket_unit: str) -> str:
        """Get x-axis label based on bucket unit."""
        match bucket_unit:
            case "second":
                return "Seconds since start"
            case "minute":
                return "Minutes since start"
            case "hour":
                return "Hours since start"
            case _:
                return "Time since start"

    @staticmethod
    def _get_y_label(bucket_unit: str) -> str:
        """Get y-axis label based on bucket unit."""
        match bucket_unit:
            case "second":
                return "Log lines per second"
            case "minute":
                return "Log lines per minute"
            case "hour":
                return "Log lines per hour"
            case _:
                return "Log lines per time unit"

    def _set_labels(self, bucket_unit: str):
        plt.xlabel(self._get_x_label(bucket_unit), labelpad=10)
        plt.ylabel(self._get_y_label(bucket_unit))

    @staticmethod
    def _activate_grid():
        plt.grid(axis="y", linestyle="--")

    def _determine_bucket_unit(self, duration_seconds: float) -> str:
        """Determine the appropriate bucket unit based on data duration using match statement.

        Args:
            duration_seconds (float): Total duration of the data in seconds.

        Returns:
            str: Bucket unit: "second", "minute", or "hour".
        """
        duration_minutes = duration_seconds / 60
        duration_hours = duration_minutes / 60

        match True:
            case _ if duration_hours >= self.min_hours_for_hour_buckets:
                return "hour"
            case _ if duration_minutes >= self.min_minutes_for_minute_buckets:
                return "minute"
            case _:
                return "second"

    @staticmethod
    def _get_time_column_name(df: pd.DataFrame, filename: str) -> str:
        if "time_bucket" in df.columns:
            return "time_bucket"
        elif "timestamp_in" in df.columns:
            return "timestamp_in"
        elif "timestamp" in df.columns:
            return "timestamp"
        else:
            raise ValueError(f"No recognized time column in {filename}")

    @staticmethod
    def _get_count_column_name(df: pd.DataFrame, filename: str) -> str:
        if "count" in df.columns:
            return "count"
        elif "count()" in df.columns:
            return "count()"
        elif "total_count" in df.columns:
            return "total_count"
        else:
            raise ValueError(f"No recognized count column in {filename}, found columns: {df.columns}")


class PipelineBacklogPlotGenerator(PlotGenerator):
    def __init__(self, test_identifier: str):
        super().__init__("pipeline_backlog", test_identifier)

    def plot(self):
        paths = ReadWriteUtils.get_modules_to_csv_filepaths(
            self.plot_name, self.test_identifier
        )
        lag = pd.read_csv(paths["Lag"])
        outcomes = pd.read_csv(paths["Outcomes"], usecols=["first_terminal_at"])
        start = self._get_start_time()
        duration = self._elapsed_seconds()
        unit, microseconds = self._determine_time_unit(duration, "seconds")
        seconds_per_unit = microseconds / 1_000_000
        _, (throughput, backlog) = plt.subplots(2, 1, figsize=(9, 6), sharex=True)

        # Bin outcomes from the actual run start. Normalize the final partial bucket by its width.
        bucket_seconds = max(1, round(duration / 60))
        edges = np.r_[np.arange(0, duration, bucket_seconds), duration]
        terminal = pd.to_datetime(
            outcomes["first_terminal_at"], utc=True, format="mixed"
        )
        completion_times = (terminal - start).dt.total_seconds().dropna()
        counts, _ = np.histogram(completion_times, bins=edges)
        throughput.stairs(
            counts / np.diff(edges), edges / seconds_per_unit, color="#23589a"
        )
        throughput.set_ylabel("First terminal\n(loglines/s)")

        lag["elapsed"] = (
            pd.to_datetime(lag["timestamp"], utc=True, format="mixed") - start
        ).dt.total_seconds().clip(lower=0) / seconds_per_unit
        for stage, samples in lag.groupby("stage", sort=False):
            if samples[LAG].notna().any():
                backlog.plot(
                    samples["elapsed"],
                    samples[LAG],
                    marker=".",
                    markersize=3,
                    label=STAGE_LABELS.get(stage, stage),
                )
        backlog.set_ylabel("Kafka offset lag")
        if lag[LAG].max() > 100:
            backlog.set_yscale("symlog", linthresh=10)
        if backlog.lines:
            backlog.legend(
                loc="upper center", bbox_to_anchor=(0.5, -0.24),
                ncols=4, fontsize=8, frameon=False,
            )
        else:
            backlog.text(
                0.5,
                0.5,
                "No Kafka lag samples",
                ha="center",
                transform=backlog.transAxes,
            )

        send_end = (
            self.metadata["end_timestamp"] - start
        ).total_seconds() / seconds_per_unit
        for axis in (throughput, backlog):
            axis.axvline(send_end, color="gray", linestyle="--", linewidth=1)
            axis.grid(alpha=0.25)
        throughput.set_title(
            "Dashed line marks the end of sending", fontsize=9, loc="left"
        )
        backlog.set_xlabel(f"Elapsed time [{unit}]")
        self._set_elapsed_axis(duration / seconds_per_unit)
        plt.tight_layout()
        self.save_to_file()


class LatenciesBoxplotGenerator(PlotGenerator):

    def __init__(
        self,
        test_identifier: str,
    ):
        plot_name = "latencies_boxplot"
        super().__init__(plot_name=plot_name, test_identifier=test_identifier)

        self.default_fig_size = (8.35, 4.8)

    def plot(
        self,
        fig_size: tuple[float, float] = None,
        y_input_unit: str = "microseconds",
    ):
        """Creates a boxplot figure showing latency distributions for different modules.

        Args:
            fig_size (tuple[float, float]): Size of the figure. Default is None.
            y_input_unit (str): Unit of the data given as input. Default: "microseconds".
        """
        self._set_up_initial_figure(fig_size)

        modules_to_csv_paths = ReadWriteUtils.get_modules_to_csv_filepaths(
            self.plot_name, self.test_identifier
        )

        data_microseconds = []
        labels = []
        max_val_us = 0

        for name, file in modules_to_csv_paths.items():
            df = pd.read_csv(file, parse_dates=["time"]).sort_values(by="time")

            if df.empty:
                continue  # skip empty datafiles

            # convert to microseconds based on input unit for standardization
            if y_input_unit == "microseconds":
                vals = df["value"]
            elif y_input_unit == "milliseconds":
                vals = df["value"] * 1000
            elif y_input_unit == "seconds":
                vals = df["value"] * (10 ** 6)
            else:
                LOGGER.warning(
                    f"Unknown input unit '{y_input_unit}', assuming microseconds"
                )
                vals = df["value"]

            vals = vals[vals > 0]
            if vals.empty:
                continue

            current_max = vals.max()
            if current_max > max_val_us:
                max_val_us = current_max

            data_microseconds.append(vals)
            labels.append(name)

        y_unit, factor = self._determine_time_unit(max_val_us, "microseconds")

        data = [d / factor for d in data_microseconds]

        self.__plot_core(data, labels)
        self._activate_grid()
        self._set_labels(y_unit)

        self.save_to_file()

    def __plot_core(self, data: list, labels: list):
        if not data:
            plt.gca().text(0.5, 0.5, "No latency samples", ha="center", transform=plt.gca().transAxes)
            return
        boxplot_style = self._get_boxplot_style()

        plt.yscale("log")
        plt.tight_layout()
        plt.boxplot(
            data,
            tick_labels=labels,
            vert=True,
            patch_artist=False,  # no filled boxes
            boxprops=boxplot_style.get("boxprops"),
            whiskerprops=boxplot_style.get("whiskerprops"),
            capprops=boxplot_style.get("capprops"),
            medianprops=boxplot_style.get("medianprops"),
            flierprops=boxplot_style.get("flierprops"),
        )
        plt.xticks(rotation=20, ha="right")

    @staticmethod
    def _get_y_label(unit: str):
        return f"Latency in module [{unit}]"

    def _set_labels(self, unit: str):
        plt.ylabel(self._get_y_label(unit))

    @staticmethod
    def _get_boxplot_style() -> dict:
        return {
            "boxprops": dict(
                color="black",
                linewidth=1,
            ),
            "whiskerprops": dict(
                color="black",
                linewidth=1,
            ),
            "capprops": dict(
                color="black",
                linewidth=1,
            ),
            "medianprops": dict(
                color="black",
                linewidth=1.5,
            ),
            "flierprops": dict(
                marker="x",
                markerfacecolor="lightgray",
                markeredgecolor="lightgray",
                markersize=4,
                linestyle="none",
            ),
        }

    @staticmethod
    def _activate_grid():
        plt.grid(axis="y", linestyle="--", linewidth=0.5, alpha=0.7)

    @staticmethod
    def _set_x_ticks():
        plt.xticks(rotation=30, ha="right")
