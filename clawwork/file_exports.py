"""Reusable file export helpers for ClawWork."""
from __future__ import annotations

import os
import re
import time
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any

from clawwork.config import settings


@dataclass
class TableExportResult:
    path: str
    row_count: int
    totals: dict[str, float] = field(default_factory=dict)


def safe_export_filename(value: str, fallback: str = "export") -> str:
    name = os.path.basename((value or "").strip())
    name = re.sub(r"[^A-Za-z0-9._()\-\u4e00-\u9fff]+", "_", name).strip("._")
    return name or fallback


def export_table_xlsx(
    *,
    title: str,
    columns: list[str],
    rows: list[dict[str, Any]],
    filename_prefix: str | None = None,
    metadata: dict[str, Any] | None = None,
    numeric_total_columns: list[str] | None = None,
    sheet_name: str | None = None,
) -> TableExportResult:
    """Export a simple business table to xlsx and return local path + public URL."""
    if not columns:
        raise ValueError("columns is required")
    if not rows:
        raise ValueError("rows is required")

    from openpyxl import Workbook
    from openpyxl.styles import Alignment, Font, PatternFill
    from openpyxl.utils import get_column_letter

    out_dir = Path(settings.file_outputs_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    safe_prefix = safe_export_filename(filename_prefix or title or "export")
    out_path = out_dir / f"{safe_prefix}_{int(time.time())}.xlsx"

    wb = Workbook()
    ws = wb.active
    ws.title = (sheet_name or title or "明细")[:31]

    max_col = len(columns)
    ws.cell(1, 1, title or "导出表格")
    ws.cell(1, 1).font = Font(size=16, bold=True)
    ws.merge_cells(start_row=1, start_column=1, end_row=1, end_column=max_col)

    current_row = 2
    metadata = metadata or {}
    if metadata:
        col = 1
        for key, value in metadata.items():
            if col > max_col:
                current_row += 1
                col = 1
            ws.cell(current_row, col, key)
            ws.cell(current_row, col).font = Font(bold=True)
            if col + 1 <= max_col:
                ws.cell(current_row, col + 1, value)
            col += 2
        current_row += 2
    else:
        current_row += 1

    header_row = current_row
    for col_idx, title_text in enumerate(columns, start=1):
        cell = ws.cell(header_row, col_idx, title_text)
        cell.font = Font(bold=True, color="FFFFFF")
        cell.fill = PatternFill("solid", fgColor="4472C4")
        cell.alignment = Alignment(horizontal="center", vertical="center")

    totals: dict[str, float] = {}
    total_columns = set(numeric_total_columns or [])
    for row_idx, item in enumerate(rows, start=header_row + 1):
        for col_idx, column in enumerate(columns, start=1):
            value = item.get(column, "")
            ws.cell(row_idx, col_idx, value)
            if column in total_columns and isinstance(value, (int, float)):
                totals[column] = totals.get(column, 0.0) + float(value)

    if total_columns:
        total_row = header_row + len(rows) + 1
        ws.cell(total_row, 1, "合计")
        for col_idx, column in enumerate(columns, start=1):
            if column in totals:
                ws.cell(total_row, col_idx, totals[column])
            ws.cell(total_row, col_idx).font = Font(bold=True)
    else:
        total_row = header_row + len(rows)

    for col_idx, column in enumerate(columns, start=1):
        max_len = len(str(column))
        for row in rows[:200]:
            max_len = max(max_len, len(str(row.get(column, ""))))
        width = min(max(max_len + 4, 10), 36)
        ws.column_dimensions[get_column_letter(col_idx)].width = width

    for row in ws.iter_rows(min_row=header_row, max_row=total_row, min_col=1, max_col=max_col):
        for cell in row:
            cell.alignment = Alignment(horizontal="center", vertical="center", wrap_text=True)
    ws.freeze_panes = ws.cell(header_row + 1, 1).coordinate

    if metadata:
        ws.cell(2, max_col, datetime.now().strftime("%Y-%m-%d %H:%M"))

    wb.save(out_path)
    return TableExportResult(path=str(out_path), row_count=len(rows), totals=totals)
