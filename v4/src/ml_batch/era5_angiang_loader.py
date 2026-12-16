"""
ERA5-Land Parquet Loader cho V4.0 Batch ML (An Giang - Đồng Tháp, 2018-2025).

Đọc trực tiếp tập dữ liệu Parquet đã xử lý sẵn (`data/processed/{train,val,test}.parquet`)
bằng PyArrow column projection & predicate pushdown để tối ưu RAM, không tải lại CDS API.
"""

from pathlib import Path
from typing import Iterable, Optional, Sequence

import pandas as pd
import pyarrow.parquet as pq

VALID_SPLITS = ("train", "val", "test")
PILOT_CELL_IDS: tuple[int, ...] = tuple(range(42))
RESEARCH_CELL_IDS: tuple[int, ...] = tuple(range(116))
DEFAULT_BASE_COLUMNS: tuple[str, ...] = (
    "cell_id",
    "t2m",
    "d2m",
    "ssrd",
    "tp",
    "et0",
    "swvl1",
    "swvl2",
    "swvl3",
)


def default_processed_dir() -> Path:
    """Trả về đường dẫn mặc định tới `data/processed` ở thư mục gốc repo."""
    return Path(__file__).resolve().parents[3] / "data" / "processed"


def load_era5_split(
    split: str,
    data_dir: Optional[Path] = None,
    cell_ids: Optional[Iterable[int]] = None,
    pilot_only: bool = False,
    columns: Optional[Sequence[str]] = None,
    required_columns: Sequence[str] = DEFAULT_BASE_COLUMNS,
) -> pd.DataFrame:
    """
    Nạp tập Parquet (`train`, `val`, hoặc `test`) cho vùng An Giang - Đồng Tháp.

    Args:
        split: Tên tập dữ liệu (`train`, `val`, `test`).
        data_dir: Thư mục chứa file Parquet. Mặc định `data/processed/`.
        cell_ids: Danh sách `research_cell_id` cần lọc (nếu None và pilot_only=True thì lấy 0..41).
        pilot_only: Nếu True và `cell_ids` là None, chỉ nạp 42 ô thí điểm (`0..41`).
        columns: Danh sách cột cần đọc (PyArrow projection) để giảm RAM.
        required_columns: Các cột tối thiểu phải tồn tại trong schema Parquet.
    """
    if split not in VALID_SPLITS:
        raise ValueError(f"Invalid split '{split}'. Expected one of {VALID_SPLITS}.")

    base_dir = Path(data_dir) if data_dir is not None else default_processed_dir()
    parquet_path = base_dir / f"{split}.parquet"
    if not parquet_path.is_file():
        raise FileNotFoundError(f"Parquet file not found: {parquet_path}")

    schema_names = set(pq.read_schema(parquet_path).names)
    missing_req = set(required_columns) - schema_names
    if missing_req:
        raise ValueError(f"Missing required columns in {parquet_path.name}: {sorted(missing_req)}")

    target_cells: Optional[list[int]] = None
    if cell_ids is not None:
        target_cells = sorted({int(c) for c in cell_ids})
    elif pilot_only:
        target_cells = list(PILOT_CELL_IDS)

    selected_cols: Optional[list[str]] = list(columns) if columns is not None else None
    if selected_cols is not None:
        missing_sel = set(selected_cols) - schema_names
        if missing_sel:
            raise ValueError(f"Requested columns not found in {parquet_path.name}: {sorted(missing_sel)}")
        if target_cells is not None and "cell_id" not in selected_cols:
            selected_cols = ["cell_id", *selected_cols]

    filters = [("cell_id", "in", target_cells)] if target_cells is not None else None
    table = pq.read_table(parquet_path, columns=selected_cols, filters=filters)
    return table.to_pandas()
