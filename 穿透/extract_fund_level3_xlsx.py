from __future__ import annotations

import argparse
import re
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Iterable

from openpyxl import Workbook, load_workbook
from fund_asset_summary import build_daily_asset_summary

try:
    import xlrd
except Exception:  # noqa: BLE001
    xlrd = None

try:
    import pdfplumber
except Exception:  # noqa: BLE001
    pdfplumber = None


REQUIRED_FIELDS = ("科目代码", "科目名称", "市值", "市值占比")


@dataclass
class ParseResult:
    parent_folder: str
    source_file: str
    sheet_name: str
    product_info: str
    fund_name: str
    amac_code: str
    valuation_date: str
    total_assets: object
    total_liabilities: object
    net_assets: object
    header_row: int
    detail_count: int
    warning: str
    holdings: list[dict[str, object]]


@dataclass
class SheetData:
    name: str
    rows: list[tuple[object, ...]]


def normalize_text(value: object) -> str:
    if value is None:
        return ""
    text = str(value).strip()
    return text.replace("\u3000", " ")


def compact_text(value: object) -> str:
    text = normalize_text(value)
    return re.sub(r"\s+", "", text)


def canonical_header(value: object) -> str | None:
    text = compact_text(value)
    text = (
        text.replace("（", "(")
        .replace("）", ")")
        .replace("％", "%")
        .replace("%)", "%")
    )

    if text == "科目代码" or ("科" in text and "目" in text and "代" in text and "码" in text):
        return "科目代码"
    if text == "科目名称" or ("科" in text and "目" in text and "名" in text and "称" in text):
        return "科目名称"
    if ("市" in text and "值" in text and "占" in text) or "占净值" in text:
        return "市值占比"
    if text == "市值" or ("市" in text and "值" in text and "占" not in text):
        return "市值"
    return None


def format_code(value: object) -> str:
    if value is None:
        return ""
    if isinstance(value, float):
        if value.is_integer():
            return str(int(value))
        return f"{value:.15g}"
    text = str(value).replace("\n", " ").strip()
    # OCR/PDF text may prepend noise chars before the subject code (e.g. "制 1031").
    # Prefer the first 4-digit-led code fragment found in the text.
    match = re.search(r"(\d{4}(?:\.[0-9A-Za-z]+)*)", text)
    if match:
        return match.group(1)
    match = re.match(r"^([0-9A-Za-z._]+)", text)
    if match:
        return match.group(1)
    return text


def format_scalar(value: object) -> object:
    if value is None:
        return ""
    return value


def discover_input_dir(root: Path, input_dir: str | None) -> Path:
    if input_dir:
        candidate = Path(input_dir).expanduser()
        if not candidate.is_absolute():
            candidate = root / candidate
        return candidate

    direct = root / "fund_level3"
    if direct.is_dir():
        return direct

    matches = sorted(path for path in root.iterdir() if path.is_dir() and path.name.startswith("fund_level3"))
    if len(matches) == 1:
        return matches[0]

    raise FileNotFoundError(
        "未找到输入目录，请通过 --input-dir 指定，例如：--input-dir fund_level3_by_parent_2026-02-27_v7"
    )


def iter_xlsx_files(input_dir: Path) -> Iterable[Path]:
    excel_files: list[Path] = []
    pdf_files: list[Path] = []

    for path in sorted(input_dir.rglob("*")):
        if not path.is_file():
            continue
        if path.name.startswith(("~$", ".~")):
            continue

        suffix = path.suffix.lower()
        if suffix in {".xlsx", ".xls"}:
            excel_files.append(path)
        elif suffix == ".pdf":
            pdf_files.append(path)

    # Strict processing order: parse all Excel files first, then parse all PDFs.
    for path in excel_files:
        yield path
    for path in pdf_files:
        yield path


def find_header_row(rows: list[tuple[object, ...]]) -> tuple[int, dict[str, int]] | None:
    for row_index, row in enumerate(rows, start=1):
        field_to_col: dict[str, int] = {}
        market_value_candidates: list[tuple[int, str]] = []
        for col_index, cell_value in enumerate(row):
            field = canonical_header(cell_value)
            if not field:
                continue
            if field == "市值":
                market_value_candidates.append((col_index, compact_text(cell_value)))
            elif field not in field_to_col:
                field_to_col[field] = col_index

        if market_value_candidates:
            next_row = rows[row_index] if row_index < len(rows) else ()
            scored: list[tuple[int, int]] = []

            for col_index, header_text in market_value_candidates:
                score = 0
                below = compact_text(row_value(next_row, col_index))
                below_right = compact_text(row_value(next_row, col_index + 1))

                if below == "本币":
                    score += 100
                elif below == "原币" and below_right == "本币":
                    # Merged "市值" header: current column is 原币, right column is 本币.
                    # Add a stronger virtual candidate for the right-side 本币 column.
                    scored.append((160, col_index + 1))
                    score -= 30
                elif below == "原币":
                    score -= 20

                if "本币" in header_text:
                    score += 50
                if "原币" in header_text:
                    score -= 40
                if header_text == "市值":
                    score += 20

                scored.append((score, col_index))

            scored.sort(key=lambda item: (item[0], item[1]), reverse=True)
            chosen_market_col = scored[0][1]

            field_to_col["市值"] = chosen_market_col

        if all(field in field_to_col for field in REQUIRED_FIELDS):
            return row_index, field_to_col
    return None


def collect_top_texts(rows: list[tuple[object, ...]], header_row: int) -> list[str]:
    texts: list[str] = []
    for row in rows[: max(header_row - 1, 1)]:
        for value in row:
            text = normalize_text(value)
            if text:
                texts.append(text)
    return texts


def choose_product_info(top_texts: list[str], fallback_text: str) -> str:
    generic_titles = {
        "估值表",
        "基金估值表",
        "资产估值表",
        "证券投资基金估值表",
        "基金资产估值表",
        "基金资产3级科目估值表",
    }
    generic_titles_compact = {compact_text(title) for title in generic_titles}
    candidates = [
        text
        for text in top_texts
        if "基金" in text
        and "估值日期" not in text
        and "科目代码" not in text
        and compact_text(text) not in generic_titles_compact
        and "基金资产3级科目" not in text
    ]
    if candidates:
        return candidates[0]

    for text in top_texts:
        if text and "估值日期" not in text and "科目代码" not in text:
            return text
    return fallback_text


def extract_amac_code(*texts: str) -> str:
    candidates: list[str] = []
    invalid_patterns = re.compile(r"^(SHEET|TABLE|PAGE)\d+$")

    for text in texts:
        if not text:
            continue
        normalized = normalize_text(text).upper()
        found = re.findall(r"[A-Z0-9]{6}", normalized)
        for candidate in found:
            if invalid_patterns.match(candidate):
                continue
            if any(char.isalpha() for char in candidate) and any(char.isdigit() for char in candidate):
                candidates.append(candidate)

    # Prefer standard-looking AMAC codes that start with S to avoid matching subject codes like 3102D5.
    for candidate in candidates:
        if candidate.startswith("S"):
            return candidate
    for candidate in candidates:
        return candidate
    return ""


def normalize_date(raw_text: str) -> str:
    digits = re.sub(r"\D", "", raw_text)
    if len(digits) >= 8:
        return f"{digits[:4]}-{digits[4:6]}-{digits[6:8]}"
    return raw_text.strip()


def extract_valuation_date(*texts: str) -> str:
    pattern = re.compile(r"(20\d{2}[-/.年]?\d{2}[-/.月]?\d{2})")
    for text in texts:
        match = pattern.search(text)
        if match:
            return normalize_date(match.group(1))

    # OCR-noisy fallback: collapse each line to digits and search for 20YYYYMMDD pattern.
    for text in texts:
        for line in str(text).splitlines():
            digits = re.sub(r"\D", "", line)
            for match in re.finditer(r"20\d{6}", digits):
                date_digits = match.group(0)
                month = int(date_digits[4:6])
                day = int(date_digits[6:8])
                if 1 <= month <= 12 and 1 <= day <= 31:
                    return f"{date_digits[:4]}-{date_digits[4:6]}-{date_digits[6:8]}"

    # Last fallback on fully merged digit stream.
    merged_digits = re.sub(r"\D", "", "\n".join(str(t) for t in texts))
    for match in re.finditer(r"20\d{6}", merged_digits):
        date_digits = match.group(0)
        month = int(date_digits[4:6])
        day = int(date_digits[6:8])
        if 1 <= month <= 12 and 1 <= day <= 31:
            return f"{date_digits[:4]}-{date_digits[4:6]}-{date_digits[6:8]}"
    return ""


def clean_fund_candidate(text: str) -> str:
    name = normalize_text(text)
    name = re.sub(r"^[A-Z0-9]{6}[_-]?", "", name, flags=re.IGNORECASE)
    name = re.sub(r"^[()]?[A-Z0-9]{6}[)]?", "", name, flags=re.IGNORECASE)
    name = re.sub(r"^(华泰证券|招商证券股份有限公司|国泰海通|申万宏源证券有限公司|中信建投证券外包业务)[_ ]*", "", name)
    name = re.sub(r"(20\d{2}[-/.年]?\d{2}[-/.月]?\d{2}).*$", "", name)
    name = re.sub(r"(资产)?估值表.*$", "", name)
    name = re.sub(r"产品估值表.*$", "", name)
    name = re.sub(r"证券投资基金估值表.*$", "", name)
    name = re.sub(r"基金资产3级科目估值表.*$", "", name)
    name = re.sub(r"[_]{2,}.*$", "", name)
    name = re.sub(r"专用表$", "", name)
    name = re.sub(r"委托资产.*$", "", name)
    return name.strip(" _-()")


def derive_fund_name(product_info: str, file_stem: str, top_texts: list[str]) -> str:
    pattern = re.compile(
        r"([A-Za-z0-9\-\u4e00-\u9fa5（）()]+?(?:FOF私募证券投资基金|私募证券投资基金|私募投资基金|证券投资基金))"
    )

    sources = [product_info, *top_texts, file_stem]
    candidates: list[tuple[int, str]] = []

    for source_index, source in enumerate(sources):
        if not source:
            continue
        for match in pattern.findall(normalize_text(source)):
            candidate = clean_fund_candidate(match)
            if candidate and "管理" not in candidate and "有限公司" not in candidate:
                candidates.append((source_index, candidate))

    for source_index, source in enumerate(sources):
        parts = [part.strip(" _") for part in re.split(r"_+", normalize_text(source)) if part.strip(" _")]
        for part in parts:
            candidate = clean_fund_candidate(part)
            if (
                candidate
                and "基金" in candidate
                and "管理" not in candidate
                and "有限公司" not in candidate
                and "基金资产3级科目" not in candidate
            ):
                candidates.append((source_index, candidate))

    if candidates:
        best_source_index = min(source_index for source_index, _ in candidates)
        best_candidates = [name for source_index, name in candidates if source_index == best_source_index]
        best_candidates.sort(key=len, reverse=True)
        return best_candidates[0]

    return clean_fund_candidate(product_info or file_stem)


def row_value(row: tuple[object, ...], index: int) -> object:
    if index < len(row):
        return row[index]
    return None


def is_detail_row(code_text: str, name_text: str) -> bool:
    if not code_text or not name_text:
        return False
    return bool(re.match(r"^\d", code_text))


def parse_subject_code(code_text: str) -> dict[str, str]:
    normalized = code_text.replace(".", "")

    level1 = ""
    level2 = ""
    level3 = ""
    level4 = ""

    if len(normalized) >= 4 and normalized[:4].isdigit():
        level1 = normalized[:4]
        remainder = normalized[4:]

        if len(remainder) >= 2:
            level2 = remainder[:2]
            remainder = remainder[2:]

        if len(remainder) >= 2:
            level3 = remainder[:2]
            remainder = remainder[2:]

        if remainder:
            level4 = remainder

    level = ""
    if level4:
        level = "4级"
    elif level3:
        level = "3级"
    elif level2:
        level = "2级"
    elif level1:
        level = "1级"

    return {
        "一级科目代码": level1,
        "二级科目代码": level2,
        "三级科目代码": level3,
        "四级科目代码": level4,
        "级别": level,
    }


def normalize_label(text: object) -> str:
    value = normalize_text(text)
    return re.sub(r"[\s:：_（）()%]", "", value)


def to_float_if_numeric(value: object) -> float | None:
    if isinstance(value, (int, float)):
        return float(value)
    text = normalize_text(value).replace(",", "")
    if re.fullmatch(r"-?\d+(?:\.\d+)?", text):
        try:
            return float(text)
        except ValueError:
            return None
    return None


def extract_summary_value(row: tuple[object, ...], value_col_index: int) -> object:
    value = row_value(row, value_col_index)
    value_num = to_float_if_numeric(value)
    if value not in (None, "") and value_num is not None and abs(value_num) > 1e-12:
        return format_scalar(value)

    numeric_cells: list[tuple[int, object, float]] = []
    for idx, cell in enumerate(row[1:], start=1):
        num = to_float_if_numeric(cell)
        if num is not None:
            numeric_cells.append((idx, cell, num))

    if numeric_cells:
        chosen = max(numeric_cells, key=lambda item: abs(item[2]))
        return format_scalar(chosen[1])
    return ""


def extract_summary_info(rows: list[tuple[object, ...]], value_col_index: int) -> dict[str, object]:
    summary_targets = {
        "资产合计": {"资产合计", "资产类合计", "资产总计"},
        "负债合计": {"负债合计", "负债类合计", "负债总计"},
        "资产净值": {"资产净值", "基金资产净值", "净资产"},
    }
    summary_info = {"资产合计": "", "负债合计": "", "资产净值": ""}

    for row in rows:
        label_cells = [normalize_label(row_value(row, i)) for i in range(min(4, len(row)))]
        label_cells = [label for label in label_cells if label]
        if not label_cells:
            continue
        for target, aliases in summary_targets.items():
            if summary_info[target] not in ("", None):
                continue
            if any(alias in cell for cell in label_cells for alias in aliases):
                summary_info[target] = extract_summary_value(row, value_col_index)

    return summary_info


def extract_numeric_candidates(text: str) -> list[float]:
    values: list[float] = []
    i = 0
    while i < len(text):
        ch = text[i]
        if ch.isdigit() or (ch == "-" and i + 1 < len(text) and text[i + 1].isdigit()):
            j = i + 1
            while j < len(text):
                c = text[j]
                if c.isspace() or c == "%":
                    break
                if c.isdigit() or c in ",.-" or ("\u4e00" <= c <= "\u9fff"):
                    j += 1
                    continue
                break
            token = text[i:j]
            cleaned = "".join(c for c in token if c.isdigit() or c in ",.-").strip(".,")
            if re.fullmatch(r"-?\d[\d,]*(?:\.\d+)?", cleaned):
                try:
                    values.append(float(cleaned.replace(",", "")))
                except ValueError:
                    pass
            i = j
        else:
            i += 1
    return values


def choose_summary_amount(values: list[float]) -> float | None:
    if not values:
        return None
    for value in values:
        if abs(value) >= 1000:
            return value
    return values[0]


def extract_summary_info_from_text_blob(text_blob: str) -> dict[str, object]:
    summary_aliases = {
        "资产合计": ["资产合计", "资产类合计", "资产总计"],
        "负债合计": ["负债合计", "负债类合计", "负债总计"],
        "资产净值": ["资产净值", "基金资产净值", "净资产"],
    }
    result = {"资产合计": "", "负债合计": "", "资产净值": ""}
    lines = [normalize_text(line) for line in normalize_text(text_blob).splitlines()]

    for target, aliases in summary_aliases.items():
        found_value: float | None = None
        for idx, line in enumerate(lines):
            for alias in aliases:
                if alias not in line:
                    continue
                after_alias = line.split(alias, 1)[1]
                values = extract_numeric_candidates(after_alias)
                found_value = choose_summary_amount(values)
                if found_value is None:
                    for offset in (1, 2):
                        if idx + offset >= len(lines):
                            break
                        values = extract_numeric_candidates(lines[idx + offset])
                        found_value = choose_summary_amount(values)
                        if found_value is not None:
                            break
                if found_value is not None:
                    break
            if found_value is not None:
                break

        if found_value is not None:
            result[target] = found_value

    return result


def load_sheet_data(path: Path) -> list[SheetData]:
    suffix = path.suffix.lower()
    if suffix == ".xlsx":
        workbook = load_workbook(path, data_only=True, read_only=False)
        try:
            return [
                SheetData(
                    name=sheet_name,
                    rows=[tuple(row) for row in workbook[sheet_name].iter_rows(values_only=True)],
                )
                for sheet_name in workbook.sheetnames
            ]
        finally:
            workbook.close()

    if suffix == ".xls":
        if xlrd is None:
            raise RuntimeError("当前环境缺少 xlrd，无法解析 .xls 文件")
        workbook = xlrd.open_workbook(path.as_posix(), formatting_info=False)
        sheets: list[SheetData] = []
        for sheet in workbook.sheets():
            rows = [tuple(sheet.row_values(rowx)) for rowx in range(sheet.nrows)]
            sheets.append(SheetData(name=sheet.name, rows=rows))
        return sheets

    if suffix == ".pdf":
        if pdfplumber is None:
            raise RuntimeError("当前环境缺少 pdfplumber，无法解析 .pdf 文件")
        sheets: list[SheetData] = []
        with pdfplumber.open(path.as_posix()) as pdf:
            for page_index, page in enumerate(pdf.pages, start=1):
                page_text = (page.extract_text() or "").strip()
                page_lines = [line.strip() for line in page_text.splitlines() if line.strip()]
                tables = page.extract_tables() or []

                if not tables and page_lines:
                    rows = [tuple([line]) for line in page_lines]
                    sheets.append(SheetData(name=f"page{page_index}_text", rows=rows))
                    continue

                for table_index, table in enumerate(tables, start=1):
                    rows: list[tuple[object, ...]] = []
                    rows.extend(tuple([line]) for line in page_lines)
                    for raw_row in table:
                        if not raw_row:
                            continue
                        row: list[object] = []
                        for cell in raw_row:
                            if cell is None:
                                row.append(None)
                                continue
                            value = str(cell).replace("\r", "\n").strip()
                            row.append(value if value else None)
                        if any(cell not in (None, "") for cell in row):
                            rows.append(tuple(row))
                    if rows:
                        sheets.append(SheetData(name=f"page{page_index}_table{table_index}", rows=rows))
        return sheets

    raise ValueError(f"不支持的文件类型: {path.suffix}")


def parse_workbook(path: Path, root_dir: Path) -> ParseResult:
    all_sheets = load_sheet_data(path)
    all_text_blob = "\n".join(
        normalize_text(cell)
        for sheet in all_sheets
        for row in sheet.rows
        for cell in row
        if normalize_text(cell)
    )

    for sheet_data in all_sheets:
        header_info = find_header_row(sheet_data.rows)
        if not header_info:
            continue

        header_row, field_to_col = header_info
        top_texts = collect_top_texts(sheet_data.rows, header_row)
        product_info = choose_product_info(top_texts, path.stem)
        amac_code = extract_amac_code(product_info, "\n".join(top_texts), path.stem, sheet_data.name)
        valuation_date = extract_valuation_date("\n".join(top_texts), path.stem, sheet_data.name)
        fund_name = derive_fund_name(product_info, path.stem, top_texts)
        summary_info = extract_summary_info(sheet_data.rows[header_row:], field_to_col["市值"])
        if any(summary_info[key] in ("", None) for key in ("资产合计", "负债合计", "资产净值")):
            summary_from_text = extract_summary_info_from_text_blob(all_text_blob)
            for key in ("资产合计", "负债合计", "资产净值"):
                if summary_info[key] in ("", None) and summary_from_text[key] not in ("", None):
                    summary_info[key] = summary_from_text[key]

        warnings: list[str] = []
        if not amac_code:
            warnings.append("未识别到协会编码")
        if not valuation_date:
            warnings.append("未识别到估值日期")
        if summary_info["资产净值"] in ("", None):
            warnings.append("未识别到资产净值")
        if summary_info["资产合计"] in ("", None):
            warnings.append("未识别到资产合计")
        if summary_info["负债合计"] in ("", None):
            warnings.append("未识别到负债合计")

        holdings: list[dict[str, object]] = []
        for row_index, row in enumerate(sheet_data.rows[header_row:], start=header_row + 1):
            code_text = format_code(row_value(row, field_to_col["科目代码"]))
            name_text = normalize_text(row_value(row, field_to_col["科目名称"]))
            if not is_detail_row(code_text, name_text):
                continue
            subject_code_info = parse_subject_code(code_text)

            holdings.append(
                {
                    "parent_folder": path.parent.name,
                    "source_file": path.relative_to(root_dir).as_posix(),
                    "sheet_name": sheet_data.name,
                    "产品名称": fund_name,
                    "基金编码": amac_code,
                    "valuation_date": valuation_date,
                    "资产合计": summary_info["资产合计"],
                    "负债合计": summary_info["负债合计"],
                    "资产净值": summary_info["资产净值"],
                    "row_no": row_index,
                    "科目代码": code_text,
                    "级别": subject_code_info["级别"],
                    "一级科目代码": subject_code_info["一级科目代码"],
                    "二级科目代码": subject_code_info["二级科目代码"],
                    "三级科目代码": subject_code_info["三级科目代码"],
                    "四级科目代码": subject_code_info["四级科目代码"],
                    "科目名称": name_text,
                    "市值": format_scalar(row_value(row, field_to_col["市值"])),
                    "市值占比": format_scalar(row_value(row, field_to_col["市值占比"])),
                }
            )

        return ParseResult(
            parent_folder=path.parent.name,
            source_file=path.relative_to(root_dir).as_posix(),
            sheet_name=sheet_data.name,
            product_info=product_info,
            fund_name=fund_name,
            amac_code=amac_code,
            valuation_date=valuation_date,
            total_assets=summary_info["资产合计"],
            total_liabilities=summary_info["负债合计"],
            net_assets=summary_info["资产净值"],
            header_row=header_row,
            detail_count=len(holdings),
            warning="；".join(warnings),
            holdings=holdings,
        )

    raise ValueError("未找到包含目标表头的工作表")


def append_rows(worksheet, headers: list[str], rows: list[dict[str, object]]) -> None:
    worksheet.append(headers)
    for row in rows:
        worksheet.append([row.get(header, "") for header in headers])


def dedupe_key(result: ParseResult) -> tuple[str, str] | None:
    fund_key = result.amac_code or result.fund_name
    if not fund_key or not result.valuation_date:
        return None
    return fund_key, result.valuation_date


def warning_count(warning: str) -> int:
    if not warning:
        return 0
    return len([part for part in warning.split("；") if part])


def result_priority(result: ParseResult) -> tuple[int, int, int, int]:
    suffix = Path(result.source_file).suffix.lower()
    source_priority = {".xlsx": 3, ".xls": 2, ".pdf": 1}.get(suffix, 0)
    summary_score = sum(1 for v in [result.total_assets, result.total_liabilities, result.net_assets] if v not in ("", None))
    # File type priority comes first so xlsx/xls always outrank pdf.
    return source_priority, summary_score, result.detail_count, -warning_count(result.warning)


def write_output(
    output_file: Path,
    fund_rows: list[dict[str, object]],
    holding_rows: list[dict[str, object]],
    errors: list[dict[str, str]],
    duplicates: list[dict[str, object]],
) -> None:
    workbook = Workbook()
    fund_sheet = workbook.active
    fund_sheet.title = "基金信息"
    append_rows(
        fund_sheet,
        [
            "parent_folder",
            "source_file",
            "sheet_name",
            "product_info",
            "fund_name",
            "amac_code",
            "valuation_date",
            "资产合计",
            "负债合计",
            "资产净值",
            "header_row",
            "detail_count",
            "warning",
        ],
        fund_rows,
    )

    holding_sheet = workbook.create_sheet("持仓明细")
    append_rows(
        holding_sheet,
        [
            "parent_folder",
            "source_file",
            "sheet_name",
            "产品名称",
            "基金编码",
            "valuation_date",
            "资产合计",
            "负债合计",
            "资产净值",
            "row_no",
            "科目代码",
            "级别",
            "一级科目代码",
            "二级科目代码",
            "三级科目代码",
            "四级科目代码",
            "科目名称",
            "市值",
            "市值占比",
        ],
        holding_rows,
    )

    detail_sheet = workbook.create_sheet("全部明细")
    append_rows(
        detail_sheet,
        [
            "产品名称",
            "基金编码",
            "valuation_date",
            "资产合计",
            "负债合计",
            "资产净值",
            "科目代码",
            "级别",
            "一级科目代码",
            "二级科目代码",
            "三级科目代码",
            "四级科目代码",
            "科目名称",
            "市值",
            "市值占比",
            "source_file",
        ],
        holding_rows,
    )

    summary_sheet = workbook.create_sheet("基金每日资产汇总")
    append_rows(
        summary_sheet,
        [
            "产品名称",
            "基金编码",
            "valuation_date",
            "股票资产市值",
            "股票资产市值占比",
            "债权资产市值",
            "债权资产市值占比",
            "衍生品合约价值",
            "衍生品合约价值占比",
            "衍生品账户权益",
            "衍生品账户权益占比",
            "现金类资产市值",
            "现金类资产市值占比",
            "其他已投资产市值",
            "其他已投资产市值占比",
            "资产合计",
            "负债合计",
            "资产净值",
        ],
        build_daily_asset_summary(holding_rows),
    )

    error_sheet = workbook.create_sheet("解析失败")
    append_rows(error_sheet, ["source_file", "error"], errors)

    duplicate_sheet = workbook.create_sheet("重复文件")
    append_rows(
        duplicate_sheet,
        [
            "基金编码或名称",
            "valuation_date",
            "保留文件",
            "跳过文件",
            "保留原因",
        ],
        duplicates,
    )

    output_file.parent.mkdir(parents=True, exist_ok=True)
    workbook.save(output_file)


def main() -> int:
    parser = argparse.ArgumentParser(description="提取 fund_level3 目录下 xlsx/xls/pdf 估值表中的基金信息与持仓明细。")
    parser.add_argument("--input-dir", help="输入目录，默认自动识别 fund_level3 或 fund_level3*。")
    parser.add_argument(
        "--output",
        default="fund_level3_extracted.xlsx",
        help="输出文件路径，默认 ./fund_level3_extracted.xlsx",
    )
    args = parser.parse_args()

    root_dir = Path.cwd()
    input_dir = discover_input_dir(root_dir, args.input_dir)
    if not input_dir.exists():
        raise FileNotFoundError(f"输入目录不存在: {input_dir}")

    errors: list[dict[str, str]] = []
    duplicates: list[dict[str, object]] = []
    parsed_results: list[ParseResult] = []

    files = list(iter_xlsx_files(input_dir))
    if not files:
        raise FileNotFoundError(f"目录中没有找到 xlsx 文件: {input_dir}")

    for path in files:
        try:
            result = parse_workbook(path, root_dir)
            parsed_results.append(result)
        except Exception as exc:  # noqa: BLE001
            errors.append(
                {
                    "source_file": path.relative_to(root_dir).as_posix(),
                    "error": str(exc),
                }
            )

    selected_results: list[ParseResult] = []
    grouped: dict[tuple[str, str], list[ParseResult]] = {}
    unresolved_results: list[ParseResult] = []

    for result in parsed_results:
        key = dedupe_key(result)
        if key is None:
            unresolved_results.append(result)
            continue
        grouped.setdefault(key, []).append(result)

    selected_results.extend(unresolved_results)

    for key, results in grouped.items():
        if len(results) == 1:
            selected_results.append(results[0])
            continue

        ordered = sorted(results, key=lambda item: (result_priority(item), item.source_file), reverse=True)
        keep = ordered[0]
        skipped = ordered[1:]

        reason = (
            f"按优先级保留（汇总完整度/明细行数/文件类型）："
            f"{Path(keep.source_file).suffix.lower()}，明细{keep.detail_count}行"
        )

        extra_warning = f"检测到同基金同日重复文件{len(skipped)}个，已仅保留当前文件"
        keep.warning = f"{keep.warning}；{extra_warning}" if keep.warning else extra_warning
        selected_results.append(keep)

        for drop in skipped:
            duplicates.append(
                {
                    "基金编码或名称": key[0],
                    "valuation_date": key[1],
                    "保留文件": keep.source_file,
                    "跳过文件": drop.source_file,
                    "保留原因": reason,
                }
            )

    fund_rows: list[dict[str, object]] = []
    holding_rows: list[dict[str, object]] = []
    for result in selected_results:
        fund_rows.append(
            {
                "parent_folder": result.parent_folder,
                "source_file": result.source_file,
                "sheet_name": result.sheet_name,
                "product_info": result.product_info,
                "fund_name": result.fund_name,
                "amac_code": result.amac_code,
                "valuation_date": result.valuation_date,
                "资产合计": result.total_assets,
                "负债合计": result.total_liabilities,
                "资产净值": result.net_assets,
                "header_row": result.header_row,
                "detail_count": result.detail_count,
                "warning": result.warning,
            }
        )
        holding_rows.extend(result.holdings)

    output_file = Path(args.output).expanduser()
    if not output_file.is_absolute():
        output_file = root_dir / output_file

    write_output(output_file, fund_rows, holding_rows, errors, duplicates)

    print(f"输入目录: {input_dir}")
    print(f"文件数: {len(files)}")
    print(f"解析成功(原始): {len(parsed_results)}")
    print(f"成功解析(去重后): {len(fund_rows)}")
    print(f"失败数: {len(errors)}")
    print(f"重复跳过文件数: {len(duplicates)}")
    print(f"持仓明细行数: {len(holding_rows)}")
    print(f"输出文件: {output_file}")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as exc:  # noqa: BLE001
        print(f"执行失败: {exc}", file=sys.stderr)
        raise
