import argparse
import os
import sys
from dataclasses import dataclass
"""
    Arguments:
        -> data_date
        -> input S3 path
        -> Country Code
        -> Outpput S3 path
    
    To-Do: 
        -> country(ISO3 - ISO2)
        -> Split timezone(to date, time)
        -> 

"""

@dataclass(frozen=True)
class WhetherDataExtractArgs:
    countries: tuple[str, ...] = ("ind",)
    static_coord_file: str = "./test/constants/latitude_longitude.csv"
    partition: tuple[str, ...] = ("2026-12-14",)
    output_path: str = "./test/output_demo/extract_data/"
    is_local: bool = True

    @classmethod
    def from_cli(cls, argv: list[str] | None = None) -> "WhetherDataExtractArgs":
        raw_argv = sys.argv[1:] if argv is None else argv
        is_local = len(raw_argv) == 0

        parser = argparse.ArgumentParser(description="PySpark weather extraction job")

        parser.add_argument(
            "--countries",
            nargs="+",
            default=list(cls.countries),
            help="Country codes (e.g., IN US GB)",
        )
        parser.add_argument(
            "--input-raw-data-path",
            default=os.getenv("STATIC_COORD_FILE", cls.static_coord_file),
            help="Path or S3 URI to static coordinate file",
        )
        parser.add_argument(
            "--partition",
            nargs="+",
            default=list(cls.partition),
            help="Partition date(s) in YYYY-MM-DD format (e.g., 2026-12-14)",
        )
        parser.add_argument(
            "--output-path",
            default=os.getenv("OUTPUT_PATH", cls.output_path),
            help="Destination path or S3 URI",
        )

        parsed = parser.parse_args(raw_argv)

        normalized_countries = tuple(c.strip() for c in parsed.countries if c.strip())
        normalized_partitions = tuple(p.strip() for p in parsed.partition if p.strip())
        cleaned_coord_file = parsed.static_coord_file.strip()
        cleaned_output_path = parsed.output_path.strip().rstrip("/")

        if not normalized_countries:
            parser.error("--countries must contain at least one non-empty value")
        if not cleaned_coord_file:
            parser.error("--static-coord-file cannot be empty")
        if not normalized_partitions:
            parser.error("--partition must contain at least one non-empty value")
        if not cleaned_output_path:
            parser.error("--output-path cannot be empty")

        return cls(
            countries=normalized_countries,
            static_coord_file=cleaned_coord_file,
            partition=normalized_partitions,
            output_path=cleaned_output_path,
            is_local=is_local,
        )
