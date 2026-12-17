import math
import time
from abc import abstractmethod
from datetime import timedelta

from src.base.logging_config import get_logger
from src.test_runner.plotting.metadata_configuration import (
    MetadataConfiguration,
)
from src.test_runner.test_types import PRODUCE_TO_TOPIC
from src.test_runner.test_types.base import BaseTest

LOGGER = get_logger("test_runner.test_types")


def scheduled_messages(rate: float, duration: float):
    """Pace an interval against absolute deadlines, without adding send time to each delay."""
    if not math.isfinite(rate) or not math.isfinite(duration) or rate <= 0 or duration <= 0:
        raise ValueError("Benchmark rate and duration must be finite and positive")

    start = time.monotonic()
    end = start + duration
    for index in range(round(rate * duration)):
        now = time.monotonic()
        if now >= end:
            break
        delay = start + index / rate - now
        if delay > 0:
            time.sleep(delay)
        if time.monotonic() >= end:
            break
        yield
    remaining = end - time.monotonic()
    if remaining > 0:
        time.sleep(remaining)


class IntervalBasedTest(BaseTest):
    """Base class for interval-based benchmark tests."""

    def __init__(
        self,
        name: str,
        interval_lengths_in_seconds: int | float | list[int | float],
        messages_per_second_in_intervals: list[float | int],
    ):
        """Initializes an interval-based test.

        Args:
            name (str): Name of the test.
            interval_lengths_in_seconds (int | float | list[int | float]): Single value to use for each interval,
                                                                           or list of lengths for each interval.
            messages_per_second_in_intervals (list[float | int]): List of message rates per interval.
                                                                  Must have same length as interval_lengths_in_seconds,
                                                                  if a list is specified there.
        """

        parameters = {
            "messages_per_second_in_intervals": messages_per_second_in_intervals,
            "interval_lengths_in_seconds": self.__normalize_intervals(
                messages_per_second_in_intervals,
                interval_lengths_in_seconds,
            ),
        }

        self.__validate_interval_data(parameters)

        super().__init__(
            name=name,
            is_interval_based=True,
            total_message_count=self.__get_total_message_count(parameters),
            parameters=parameters,
        )

    def _execute_core(self):
        """Executes the test by repeatedly executing single intervals.

        Updates the progress bar's interval information.
        """
        messages_per_second_in_intervals = self.metadata["parameters"][
            "messages_per_second_in_intervals"
        ]
        interval_lengths_in_seconds = self.metadata["parameters"][
            "interval_lengths_in_seconds"
        ]
        current_index = 0

        for i in range(len(messages_per_second_in_intervals)):
            self.custom_fields["interval"].update_mapping(interval_number=i + 1)
            current_index = self.__execute_single_interval(
                current_index=current_index,
                messages_per_second=messages_per_second_in_intervals[i],
                length_in_seconds=interval_lengths_in_seconds[i],
            )

    def __execute_single_interval(
        self,
        current_index: int,
        messages_per_second: float | int,
        length_in_seconds: float | int,
    ) -> int:
        """Executes a single interval and updates the progress bar accordingly.

        Args:
            current_index (int): Index of the current iteration
            messages_per_second (float | int): Data rate of the current iteration
            length_in_seconds (float | int): Interval length of the current iteration

        Returns:
            Index of the iteration after this interval
        """
        for _ in scheduled_messages(messages_per_second, length_in_seconds):
            try:
                self.kafka_producer.produce(
                    PRODUCE_TO_TOPIC,
                    self.dataset_generator.generate_random_logline(),
                )

                current_index += 1
                self.custom_fields["message_count"].update_mapping(
                    current_message_count=current_index
                )
                self.progress_bar.update(
                    min(
                        self._get_time_elapsed() / self.__get_total_duration() * 100,
                        100,
                    )
                )

            except Exception as err:
                LOGGER.error(f"{err=}")

        LOGGER.debug(f"Finish interval with {messages_per_second} msg/s")
        return current_index

    def __get_total_duration(self) -> timedelta:
        """Calculates the total duration of the test run.

        Returns:
            timedelta: Duration of the full test run (sum of all intervals).
        """
        interval_lengths_in_seconds = self.metadata["parameters"][
            "interval_lengths_in_seconds"
        ]

        return timedelta(seconds=sum(interval_lengths_in_seconds))

    @staticmethod
    def __get_total_message_count(parameters: dict) -> int:
        """Calculates expected total message count.

        Args:
            parameters (dict): Test parameters containing interval data.

        Returns:
            int: Expected number of messages sent throughout the entire test run, rounded to integers.
        """
        messages_per_second_in_intervals = parameters[
            "messages_per_second_in_intervals"
        ]
        interval_lengths_in_seconds = parameters["interval_lengths_in_seconds"]
        total_message_count = 0

        for i in range(len(interval_lengths_in_seconds)):
            total_message_count += (
                interval_lengths_in_seconds[i] * messages_per_second_in_intervals[i]
            )
        return round(total_message_count)

    @staticmethod
    def __normalize_intervals(
        messages_per_second_in_intervals: list[float | int],
        intervals: float | int | list[float | int],
    ) -> list[float | int]:
        """Normalizes interval lengths to a list format.

        Args:
            messages_per_second_in_intervals (list[float | int]): Reference list of message rates.
            intervals (float | int | list[float | int]): Single interval length or list of interval lengths.

        Returns:
            list[float | int]: List of interval lengths. If single value was given, all entries are the same.
        """
        if not isinstance(intervals, list):
            intervals = [
                intervals for _ in range(len(messages_per_second_in_intervals))
            ]

        return intervals

    @staticmethod
    def __validate_interval_data(parameters: dict):
        """Validates that interval lengths and message rates match.

        Args:
            parameters (dict): Test parameters containing interval data.

        Raises:
            ValueError: If lengths of interval lists do not match.
        """
        messages_per_second_in_intervals = parameters[
            "messages_per_second_in_intervals"
        ]
        interval_lengths_in_seconds = parameters["interval_lengths_in_seconds"]

        if len(interval_lengths_in_seconds) != len(messages_per_second_in_intervals):
            raise ValueError("Different lengths of interval lists. Must be equal.")

    @abstractmethod
    def _BaseTest__get_metadata_configuration(self) -> MetadataConfiguration:
        """Must be implemented by subclasses."""
        raise NotImplementedError


class SingleIntervalTest(BaseTest):
    """Benchmark Test implementation for Long Term Test:
    Keeps a consistent rate for a specific time span."""

    def __init__(
        self,
        name: str,
        full_length_in_minutes: float | int,
        messages_per_second: float | int,
    ):
        """Initializes a single interval test.

        Args:
            name (str): Name of the test.
            full_length_in_minutes (float | int): Duration in minutes for which to send messages.
            messages_per_second (float | int): Number of messages per second when sending messages.
        """

        parameters = {
            "messages_per_second": messages_per_second,
            "full_length_in_minutes": full_length_in_minutes,
        }

        super().__init__(
            name=name,
            is_interval_based=False,
            total_message_count=self.__get_total_message_count(parameters),
            parameters=parameters,
        )

    def _execute_core(self):
        """Produces messages for the specified duration.

        Updates the progress bar accordingly.
        """
        messages_per_second = self.metadata["parameters"]["messages_per_second"]
        full_length_in_minutes = self.metadata["parameters"]["full_length_in_minutes"]
        current_index = 0

        for _ in scheduled_messages(messages_per_second, full_length_in_minutes * 60):
            try:
                self.kafka_producer.produce(
                    PRODUCE_TO_TOPIC,
                    self.dataset_generator.generate_random_logline(),
                )

                current_index += 1
                self.custom_fields["message_count"].update_mapping(
                    current_message_count=current_index
                )
                self.progress_bar.update(
                    min(
                        self._get_time_elapsed()
                        / timedelta(minutes=full_length_in_minutes)
                        * 100,
                        100,
                    )  # current time elapsed relative to full duration
                )

            except Exception as err:
                LOGGER.error(f"{err=}")

        self.progress_bar.update(100)

    @staticmethod
    def __get_total_message_count(parameters: dict):
        """Calculates expected total message count.

        Returns:
            int: Expected number of messages sent throughout the entire test run, rounded to integers.
        """
        messages_per_second = parameters["messages_per_second"]
        full_length_in_minutes = parameters["full_length_in_minutes"]

        return round(messages_per_second * full_length_in_minutes * 60)

    @abstractmethod
    def _BaseTest__get_metadata_configuration(self) -> MetadataConfiguration:
        """Must be implemented by subclasses."""
        raise NotImplementedError
