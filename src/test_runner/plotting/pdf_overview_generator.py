import datetime
import os.path
from csv import DictReader
from pathlib import Path

import pymupdf

from src import BASE_DIR
from src.base.logging_config import get_logger
from src.base.utils import ReadWriteUtils
from src.test_runner.backlog import STAGE_LABELS
from src.test_runner.plotting.boxes import (
    MainTitleBox,
    SectionTitleBox,
    SectionContentImageBox,
    SectionSubtitleBox,
    SectionDoubleTitleBox,
    SectionDoubleSubtitleBox,
    SectionContentMetadataBox,
)
from src.test_runner.plotting.metadata_configuration import (
    MetadataConfiguration,
    RampUpMetadata,
)
from src.test_runner.plotting.metadata_information import (
    DurationMetadataInformation,
    SingleMetadataInformation,
)
from src.test_runner.plotting.plot_generator import (
    LatencyComparisonPlotGenerator,
    EnteringProcessedTotalPlotGenerator,
    FillLevelsComparisonPlotGenerator,
    LatenciesBoxplotGenerator,
    EnteringProcessedPerTimePlotGenerator,
)

LOGGER = get_logger()


class PDFOverviewGenerator:
    """Combines multiple plots and test information in a PDF document."""

    def __init__(self, metadata_configuration: MetadataConfiguration):
        """Initializes the PDF overview generator.

        Args:
            metadata_configuration (MetadataConfiguration): Configuration for extracting and formatting
                                                            test-specific metadata.
        """
        self.page_width, self.page_height = 595, 842  # page dimension: A4 portrait
        self.standard_page_margin = {"left": 50, "right": 50, "top": 50, "bottom": 50}

        self.document = pymupdf.open()
        self.boxes = {}
        self.row_heights = {}

        self.metadata_configuration = metadata_configuration

    def setup_first_page_layout(
        self,
        test_identifier: str = None,
        input_file_paths: dict[str, Path] = None,
        benchmark_test_date: datetime.date = datetime.date.today(),
    ):
        """Adds the first page and configures its layout.

        Args:
            test_identifier (str): Identifying name of the benchmark_results directory for this test. Usually
                                   of the form "20250101_120000_ramp_up".
            input_file_paths (dict[str, Path]): Dictionary of input file paths for each figure position. Is set
                                                automatically to point to the graphs in
                                                'heiDGAF/benchmark_results/[TEST_DIRECTORY_IDENTIFIER]/graphs' and
                                                the metadata file
                                                'heiDGAF/benchmark_results/[TEST_DIRECTORY_IDENTIFIER]/metadata.yml'.
            benchmark_test_date (datetime.date): Date on which the test finished. Default: today.

        Raises:
            ValueError: If neither test_identifier nor input_file_paths are provided.
        """
        if input_file_paths is None and test_identifier is not None:
            input_file_paths = {
                "main_graph": Path(
                    BASE_DIR
                    / "benchmark_results"
                    / test_identifier
                    / "graphs"
                    / "latency_comparison.png"
                ),
                "first_detail_graph": Path(
                    BASE_DIR
                    / "benchmark_results"
                    / test_identifier
                    / "graphs"
                    / "latencies_boxplot.png"
                ),
                "second_detail_graph": Path(
                    BASE_DIR
                    / "benchmark_results"
                    / test_identifier
                    / "graphs"
                    / "fill_levels_comparison.png"
                ),
                "third_detail_graph": Path(
                    BASE_DIR
                    / "benchmark_results"
                    / test_identifier
                    / "graphs"
                    / "entering_processed_total.png"
                ),
                "fourth_detail_graph": Path(
                    BASE_DIR
                    / "benchmark_results"
                    / test_identifier
                    / "graphs"
                    / "entering_processed_per_time.png"
                ),
                "metadata": Path(
                    BASE_DIR / "benchmark_results" / test_identifier / "metadata.yml"
                ),
            }
        elif input_file_paths is None and test_identifier is None:
            raise ValueError("Either test_identifier or input_file_paths must be set")

        metadata = ReadWriteUtils.get_metadata(test_identifier)

        page_margin, usable_width, usable_height = self.__prepare_overview_page()

        self.boxes["overview_page"]["main_title_row"].append(
            MainTitleBox(
                page=self.document[0],  # first page
                page_margin=page_margin,
                width=usable_width,
                height=self.row_heights["overview_page"][0] * usable_height,
                top_padding=sum(self.row_heights["overview_page"][:0]) * usable_height,
            ).fill(
                test_name=metadata["test_name"],
                test_date=benchmark_test_date,
                generation_date=datetime.date.today(),
            )
        )

        self.boxes["overview_page"]["metadata_title_row"].append(
            SectionTitleBox(
                page=self.document[0],
                page_margin=page_margin,
                width=usable_width,
                height=self.row_heights["overview_page"][1] * usable_height,
                top_padding=sum(self.row_heights["overview_page"][:1]) * usable_height,
            ).fill(text="Metadata and parameters")
        )

        summary = self.metadata_configuration.get(metadata, test_identifier)
        observed_through = metadata.get("observed_through")
        if observed_through is not None and (1, 4) not in summary:
            summary[(1, 4)] = DurationMetadataInformation(
                title="Observation duration",
                value=observed_through - metadata["start_timestamp"],
            )
        if "complete" in metadata:
            summary[(1, 5)] = SingleMetadataInformation(
                title="Run status",
                value="Complete" if metadata["complete"] else "Incomplete",
            )
            summary[(2, 4)] = SingleMetadataInformation(
                title="Kafka acknowledged",
                value=f"{metadata['kafka_acknowledged']:,}",
            )
            summary[(2, 5)] = SingleMetadataInformation(
                title="Terminal observed",
                value=f"{metadata['terminal']:,}",
            )
        self.boxes["overview_page"]["metadata_row"].append(
            SectionContentMetadataBox(
                page=self.document[0],
                page_margin=page_margin,
                width=usable_width,
                height=self.row_heights["overview_page"][2] * usable_height,
                top_padding=sum(self.row_heights["overview_page"][:2]) * usable_height,
            ).fill(summary)
        )

        self.boxes["overview_page"]["main_graph_title_row"].append(
            SectionTitleBox(
                page=self.document[0],
                page_margin=page_margin,
                width=usable_width,
                height=self.row_heights["overview_page"][3] * usable_height,
                top_padding=sum(self.row_heights["overview_page"][:3]) * usable_height,
            ).fill(text="Latency graphs")
        )

        self.boxes["overview_page"]["main_graph_subtitle_row"].append(
            SectionSubtitleBox(
                page=self.document[0],
                page_margin=page_margin,
                width=usable_width,
                height=self.row_heights["overview_page"][4] * usable_height,
                top_padding=sum(self.row_heights["overview_page"][:4]) * usable_height,
            ).fill(text="Comparison of all modules")
        )

        self.boxes["overview_page"]["main_graph_row"].append(
            SectionContentImageBox(
                page=self.document[0],
                page_margin=page_margin,
                width=usable_width,
                height=self.row_heights["overview_page"][5] * usable_height,
                top_padding=sum(self.row_heights["overview_page"][:5]) * usable_height,
            ).fill(file_path=input_file_paths["main_graph"])
        )

        self.boxes["overview_page"]["first_detail_graphs_titles_row"].append(
            SectionDoubleTitleBox(
                page=self.document[0],
                page_margin=page_margin,
                width=usable_width,
                height=self.row_heights["overview_page"][6] * usable_height,
                top_padding=sum(self.row_heights["overview_page"][:6]) * usable_height,
            ).fill(text_1="Latency comparison boxplot", text_2="Fill levels")
        )

        self.boxes["overview_page"]["first_detail_graphs_subtitles_row"].append(
            SectionDoubleSubtitleBox(
                page=self.document[0],
                page_margin=page_margin,
                width=usable_width,
                height=self.row_heights["overview_page"][7] * usable_height,
                top_padding=sum(self.row_heights["overview_page"][:7]) * usable_height,
            ).fill(
                text_1="Min/max/median per module", text_2="Comparison of all modules"
            )
        )

        self.boxes["overview_page"]["first_detail_graphs_row"].append(
            SectionContentImageBox(
                page=self.document[0],
                page_margin=page_margin,
                width=usable_width / 2,
                height=self.row_heights["overview_page"][8] * usable_height,
                top_padding=sum(self.row_heights["overview_page"][:8]) * usable_height,
            ).fill(file_path=input_file_paths["first_detail_graph"])
        )
        self.boxes["overview_page"]["first_detail_graphs_row"].append(
            SectionContentImageBox(
                page=self.document[0],
                page_margin=page_margin,
                width=usable_width / 2,
                height=self.row_heights["overview_page"][8] * usable_height,
                top_padding=sum(self.row_heights["overview_page"][:8]) * usable_height,
                left_padding=usable_width / 2,
            ).fill(file_path=input_file_paths["second_detail_graph"])
        )

        self.boxes["overview_page"]["second_detail_graphs_title_row"].append(
            SectionTitleBox(
                page=self.document[0],
                page_margin=page_margin,
                width=usable_width,
                height=self.row_heights["overview_page"][9] * usable_height,
                top_padding=sum(self.row_heights["overview_page"][:9]) * usable_height,
            ).fill(text="Loglines received and reaching a first terminal outcome")
        )

        self.boxes["overview_page"]["second_detail_graphs_subtitles_row"].append(
            SectionDoubleSubtitleBox(
                page=self.document[0],
                page_margin=page_margin,
                width=usable_width,
                height=self.row_heights["overview_page"][10] * usable_height,
                top_padding=sum(self.row_heights["overview_page"][:10]) * usable_height,
            ).fill(text_1="Accumulated to points in time", text_2="Per time period")
        )

        self.boxes["overview_page"]["second_detail_graphs_row"].append(
            SectionContentImageBox(
                page=self.document[0],
                page_margin=page_margin,
                width=usable_width / 2,
                height=self.row_heights["overview_page"][11] * usable_height,
                top_padding=sum(self.row_heights["overview_page"][:11]) * usable_height,
            ).fill(file_path=input_file_paths["third_detail_graph"])
        )
        self.boxes["overview_page"]["second_detail_graphs_row"].append(
            SectionContentImageBox(
                page=self.document[0],
                page_margin=page_margin,
                width=usable_width / 2,
                height=self.row_heights["overview_page"][11] * usable_height,
                top_padding=sum(self.row_heights["overview_page"][:11]) * usable_height,
                left_padding=usable_width / 2,
            ).fill(file_path=input_file_paths["fourth_detail_graph"])
        )

    def add_backlog_page(self, directory: Path, metadata: dict):
        page = self.document.new_page(width=self.page_width, height=self.page_height)
        left, right = 50, self.page_width - 50
        page.insert_text((left, 65), "Pipeline backlog", fontsize=18, fontname="hebo")
        page.insert_image(
            pymupdf.Rect(left, 78, right, 410),
            filename=directory / "graphs/pipeline_backlog.png",
        )

        page.insert_text(
            (left, 430), "Kafka offset lag by stage", fontsize=12, fontname="hebo"
        )
        columns = [
            (left, "Stage", "stage"),
            (182, "Start", "start"),
            (248, "Peak", "peak"),
            (315, "Send end", "send_end"),
            (390, "Cutoff", "cutoff"),
            (460, "Window growth", "measurement_growth"),
        ]
        y = 449
        for x, label, _ in columns:
            page.insert_text((x, y), label, fontsize=9, fontname="hebo")
        for row in metadata["kafka_stage_backlog"]:
            y += 14
            for x, _, field in columns:
                value = row[field]
                text = (
                    STAGE_LABELS.get(value, value)
                    if field == "stage"
                    else (
                        f"{value:+,}"
                        if field == "measurement_growth" and value is not None
                        else f"{value:,}" if value is not None else "-"
                    )
                )
                page.insert_text((x, y), text, fontsize=9)
        y += 20
        page.insert_text(
            (left, y),
            "Lag uses sampled offsets, which can include transaction markers.",
            fontsize=9,
        )
        y += 14
        page.insert_text(
            (left, y),
            "Window growth covers measurement for fixed-rate tests and sending for other tests.",
            fontsize=9,
        )
        if metadata.get("kafka_monitoring_topics_without_commits"):
            y += 14
            page.insert_text(
                (left, y),
                "heiDGAF LogServer and Monitoring lag require committed offsets.",
                fontsize=9,
            )
        if metadata.get("outcome_source") == "kafka":
            y += 14
            page.insert_text(
                (left, y),
                "Terminal outcomes come from Kafka. Stage telemetry comes from ClickHouse.",
                fontsize=9,
            )

        y += 26
        page.insert_text(
            (left, y), "Open batches at cutoff", fontsize=12, fontname="hebo"
        )
        y += 17
        if not metadata["open_batches_available"]:
            page.insert_text((left, y), "Batch telemetry unavailable.", fontsize=9)
            return
        with (directory / "data/open_batches.csv").open() as file:
            batches = sorted(
                DictReader(file),
                key=lambda row: float(row["oldest_age_seconds"]),
                reverse=True,
            )
        if not batches:
            page.insert_text(
                (left, y),
                "No unmatched inspector or detector batch starts recorded.",
                fontsize=9,
            )
            return
        page.insert_text(
            (left, y),
            "In flight, progress unknown. Oldest open batches shown below.",
            fontsize=9,
        )
        for batch in batches[:4]:
            y += 14
            stage = STAGE_LABELS.get(batch["stage"].split(".", 1)[0], batch["stage"])
            label = f"{stage} / {batch['instance']}" if batch["instance"] else stage
            age = float(batch["oldest_age_seconds"])
            page.insert_text(
                (left, y),
                f"{label[:60]}   {batch['open_batches']} open   oldest {age:.1f} s",
                fontsize=9,
            )
        y += 16
        page.insert_text(
            (left, y),
            "See the open-batch CSV for the full inspector and detector breakdown.",
            fontsize=9,
        )

    def __prepare_overview_page(self):
        page_margin = self.standard_page_margin.copy()

        usable_width = (
            self.page_width - page_margin.get("left") - page_margin.get("right")
        )
        usable_height = (
            self.page_height - page_margin.get("top") - page_margin.get("bottom")
        )

        page = self.document.new_page(  # noqa
            0,  # insertion point: begin of document
            width=self.page_width,
            height=self.page_height,
        )

        self.__prepare_overview_page_boxes()
        self.__prepare_overview_page_row_heights()

        return page_margin, usable_width, usable_height

    def __prepare_overview_page_boxes(self):
        self.boxes["overview_page"] = {
            "main_title_row": [],  # 1st row
            "metadata_title_row": [],  # 2nd row
            "metadata_row": [],  # 3rd row
            "main_graph_title_row": [],  # 4th row
            "main_graph_subtitle_row": [],  # 5th row
            "main_graph_row": [],  # 6th row
            "first_detail_graphs_titles_row": [],  # 7th row
            "first_detail_graphs_subtitles_row": [],  # 8th row
            "first_detail_graphs_row": [],  # 9th row
            "second_detail_graphs_title_row": [],  # 10th row
            "second_detail_graphs_subtitles_row": [],  # 11th row
            "second_detail_graphs_row": [],  # 12th row
        }

    def __prepare_overview_page_row_heights(self):
        self.row_heights["overview_page"] = [
            0.045,  # 1st row: main_title_row
            0.025,  # 2nd row: metadata_title_row
            0.1,  # 3rd row: metadata_row
            0.025,  # 4th row: main_graph_title_row
            0.025,  # 5th row: main_graph_subtitle_row
            0.28,  # 6th row: main_graph_row
            0.025,  # 7th row: first_detail_graphs_titles_row
            0.025,  # 8th row: first_detail_graphs_subtitles_row
            0.2,  # 9th row: first_detail_graphs_row
            0.025,  # 10th row: second_detail_graphs_title_row
            0.025,  # 11th row: second_detail_graphs_subtitles_row
            0.2,  # 12th row: second_detail_graphs_row
        ]

    def save_file(self, relative_output_directory_path: Path, output_filename: str):
        """Stores the document as a file.

        Args:
            relative_output_directory_path (Path): Path to the directory in which to store the output file, relative to
                        the project base directory
            output_filename (str): Filename the output file should have, without file type
        """
        absolute_output_directory_path = BASE_DIR / relative_output_directory_path
        os.makedirs(absolute_output_directory_path, exist_ok=True)

        relative_output_filename = (
            relative_output_directory_path / f"{output_filename}.pdf"
        )
        absolute_output_filename = (
            absolute_output_directory_path / f"{output_filename}.pdf"
        )

        try:
            self.document.save(absolute_output_filename, garbage=4, deflate=True)
            LOGGER.info(
                f"Successfully stored document under {relative_output_filename}"
            )
        except ValueError as err:  # includes zero page error
            LOGGER.error(err)


# Only for testing
if __name__ == "__main__":
    test_identifier = "20251214_134551_ramp_up"
    intervals_in_seconds = [30, 30]
    data_rates_per_interval = [1, 10]

    LatencyComparisonPlotGenerator(
        test_identifier=test_identifier,
        intervals_in_sec=intervals_in_seconds,
        data_rates_per_interval=data_rates_per_interval,
    ).plot()

    LatenciesBoxplotGenerator(
        test_identifier=test_identifier,
    ).plot()

    FillLevelsComparisonPlotGenerator(
        test_identifier=test_identifier,
        intervals_in_sec=intervals_in_seconds,
    ).plot()

    EnteringProcessedTotalPlotGenerator(
        test_identifier=test_identifier,
        intervals_in_sec=intervals_in_seconds,
    ).plot()

    EnteringProcessedPerTimePlotGenerator(
        test_identifier=test_identifier,
    ).plot()

    generator = PDFOverviewGenerator(
        metadata_configuration=RampUpMetadata(),
    )

    generator.setup_first_page_layout(
        test_identifier=test_identifier,
        benchmark_test_date=datetime.date(2025, 11, 17),
    )

    generator.save_file(Path("testing_reports"), "report")
