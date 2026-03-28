from __future__ import annotations

import argparse
import re
import sys
from collections import defaultdict
from datetime import date, datetime
from pathlib import Path

from openpyxl import Workbook, load_workbook
from fund_asset_summary import build_daily_asset_summary as base_build_daily_asset_summary


REQUIRED_HEADERS = ("FundName", "Date", "Code", "Name", "NetValueRatio_MV")
SUMMARY_ALIASES = {
    "资产合计": ("资产类合计", "资产合计", "资产总计"),
    "负债合计": ("负债类合计", "负债合计", "负债总计"),
    "资产净值": ("基金资产净值", "资产净值", "净资产"),
}
PENETRATION_SOURCE_SHEET = "基金每日资产汇总"
PENETRATION_JOIN_PREFIX = "穿透_"
PENETRATION_FIELDS = [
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
]


def normalize_text(value: object) -> str:
    if value is None:
        return ""
    return str(value).strip().replace("\u3000", " ")


def canonical_col_name(value: object) -> str:
    text = normalize_text(value).lower()
    return text.replace("_", "").replace(" ", "")


def compact_name(value: object) -> str:
    text = normalize_text(value).replace("（", "(").replace("）", ")")
    # OCR 噪声兜底：有些 PDF 会把名称里夹入“伪/僞/偽”，匹配前统一剔除。
    text = text.replace("伪", "").replace("僞", "").replace("偽", "")
    return re.sub(r"\s+", "", text)


def build_name_match_keys(name: object) -> list[str]:
    raw = compact_name(name)
    if not raw:
        return []

    # 使用稳定顺序，避免 set 的遍历随机性导致不同运行结果抖动。
    candidates = [
        raw,
        re.sub(r"[A-D]类$", "", raw),
        re.sub(r"[A-D]$", "", raw),
        re.sub(r"[_-]?[A-D]类$", "", raw),
        re.sub(r"[_-]?[A-D]$", "", raw),
        re.sub(r"(私募证券投资基金)[A-D]类$", r"\1", raw),
        re.sub(r"(私募证券投资基金)[A-D]$", r"\1", raw),
    ]

    ordered_keys: list[str] = []
    seen: set[str] = set()
    for key in candidates:
        if not key:
            continue
        for variant in (key, re.sub(r"[：:][A-Z0-9]{6,}$", "", key)):
            if variant and variant not in seen:
                seen.add(variant)
                ordered_keys.append(variant)

    return ordered_keys


def format_code(value: object) -> str:
    if value is None:
        return ""
    if isinstance(value, float):
        if value.is_integer():
            return str(int(value))
        return f"{value:.15g}"
    text = str(value).replace("\n", " ").strip()
    match = re.match(r"^([0-9A-Za-z._]+)", text)
    if match:
        return match.group(1)
    return text


def to_number(value: object) -> float:
    if value in (None, ""):
        return 0.0
    if isinstance(value, (int, float)):
        return float(value)
    text = str(value).replace(",", "").strip()
    if not text:
        return 0.0
    try:
        return float(text)
    except ValueError:
        return 0.0


def first_non_empty(values: list[object]) -> object:
    for value in values:
        if value not in (None, ""):
            return value
    return ""


def normalize_date(value: object) -> str:
    if isinstance(value, datetime):
        return value.strftime("%Y-%m-%d")
    if isinstance(value, date):
        return value.strftime("%Y-%m-%d")
    text = normalize_text(value)
    digits = re.sub(r"\D", "", text)
    if len(digits) >= 8:
        return f"{digits[:4]}-{digits[4:6]}-{digits[6:8]}"
    return text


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


def is_detail_row(code_text: str, name_text: str) -> bool:
    if not code_text or not name_text:
        return False
    return bool(re.match(r"^\d", code_text))


def append_rows(sheet, headers: list[str], rows: list[dict[str, object]]) -> None:
    sheet.append(headers)
    for row in rows:
        sheet.append([row.get(header, "") for header in headers])


def load_penetration_lookup(
    penetration_file: Path, sheet_name: str
) -> tuple[dict[str, dict[str, object]], dict[str, dict[str, object]]]:
    if not penetration_file.exists():
        raise FileNotFoundError(f"穿透来源文件不存在: {penetration_file}")

    workbook = load_workbook(penetration_file, data_only=True, read_only=True)
    try:
        if sheet_name not in workbook.sheetnames:
            raise ValueError(f"穿透来源缺少工作表: {sheet_name}")
        sheet = workbook[sheet_name]
        rows = sheet.iter_rows(values_only=True)
        header = list(next(rows))
        idx = {normalize_text(name): i for i, name in enumerate(header)}

        required = [field for field in PENETRATION_FIELDS if field not in idx]
        if required:
            raise ValueError(f"穿透来源缺少字段: {', '.join(required)}")

        code_lookup: dict[str, dict[str, object]] = {}
        name_lookup: dict[str, dict[str, object]] = {}
        for row in rows:
            fund_code = normalize_text(row[idx["基金编码"]]).upper()
            record = {field: row[idx[field]] for field in PENETRATION_FIELDS}

            if not fund_code:
                continue
            if fund_code not in code_lookup:
                code_lookup[fund_code] = record

            product_name = row[idx["产品名称"]]
            for key in build_name_match_keys(product_name):
                if key not in name_lookup:
                    name_lookup[key] = record

        return code_lookup, name_lookup
    finally:
        workbook.close()


def pick_header_indices(headers: list[object]) -> dict[str, int]:
    normalized_to_index: dict[str, int] = {}
    canonical_to_indices: dict[str, list[int]] = defaultdict(list)
    for idx, value in enumerate(headers):
        text = normalize_text(value)
        if text and text not in normalized_to_index:
            normalized_to_index[text] = idx
        canonical = canonical_col_name(value)
        if canonical:
            canonical_to_indices[canonical].append(idx)

    missing = [header for header in REQUIRED_HEADERS if header not in normalized_to_index]
    if missing:
        raise ValueError(f"输入文件缺少必需列: {', '.join(missing)}")

    result = {header: normalized_to_index[header] for header in REQUIRED_HEADERS}
    if "PMID" in normalized_to_index:
        result["PMID"] = normalized_to_index["PMID"]

    market_value_candidates: list[int] = []
    # 优先本币市值列
    for header_text, idx in normalized_to_index.items():
        if "市值" in header_text and "本币" in header_text:
            market_value_candidates.append(idx)
    # 常见英文字段
    for key in ("marketvalue", "closemarketvalue"):
        for idx in canonical_to_indices.get(key, []):
            market_value_candidates.append(idx)
    # 其他市值列（排除原币）
    for header_text, idx in normalized_to_index.items():
        if "市值" in header_text and "原币" not in header_text:
            market_value_candidates.append(idx)

    deduped: list[int] = []
    seen: set[int] = set()
    for idx in market_value_candidates:
        if idx not in seen:
            seen.add(idx)
            deduped.append(idx)
    if not deduped:
        raise ValueError("输入文件缺少可用市值列（未识别到本币/市值字段）")
    result["_market_value_candidates"] = deduped
    return result


def pick_market_value(row: tuple[object, ...], col: dict[str, int]) -> object:
    values: list[object] = []
    for idx in col.get("_market_value_candidates", []):
        if idx < len(row):
            values.append(row[idx])
    return first_non_empty(values)


def extract_group_summary(rows: list[tuple[object, ...]], col: dict[str, int]) -> dict[tuple[str, str, str], dict[str, object]]:
    collector: dict[tuple[str, str, str], dict[str, dict[str, list[float]]]] = defaultdict(
        lambda: {target: {"exact": [], "prefix": []} for target in SUMMARY_ALIASES}
    )

    for row in rows:
        fund_name = normalize_text(row[col["FundName"]])
        valuation_date = normalize_date(row[col["Date"]])
        fund_code = normalize_text(row[col["PMID"]]) if "PMID" in col else ""
        group_key = (fund_name, fund_code, valuation_date)

        label = normalize_text(row[col["Code"]])
        market_value = to_number(pick_market_value(row, col))

        for target, aliases in SUMMARY_ALIASES.items():
            for alias in aliases:
                if label == alias:
                    collector[group_key][target]["exact"].append(market_value)
                elif label.startswith(alias + ":"):
                    collector[group_key][target]["prefix"].append(market_value)

    summary: dict[tuple[str, str, str], dict[str, object]] = {}
    for key, bucket in collector.items():
        row_summary: dict[str, object] = {}
        for target in SUMMARY_ALIASES:
            exact_values = bucket[target]["exact"]
            prefix_values = bucket[target]["prefix"]
            if exact_values:
                row_summary[target] = sum(exact_values)
            elif prefix_values:
                row_summary[target] = sum(prefix_values)
            else:
                row_summary[target] = ""
        summary[key] = row_summary
    return summary


def build_daily_asset_summary(holding_rows: list[dict[str, object]]) -> list[dict[str, object]]:
    # 直投部分完全复用 fund_asset_summary.py 的口径。
    base_rows = base_build_daily_asset_summary(holding_rows)
    grouped: dict[tuple[str, str, str], dict[str, object]] = {}
    for row in base_rows:
        key = (str(row.get("产品名称", "")), str(row.get("基金编码", "")), str(row.get("valuation_date", "")))
        grouped[key] = {
            **row,
            "直投股票资产市值": to_number(row.get("股票资产市值")),
            "直投债权资产市值": to_number(row.get("债权资产市值")),
            "直投衍生品合约价值": to_number(row.get("衍生品合约价值")),
            "直投衍生品账户权益": to_number(row.get("衍生品账户权益")),
            "直投现金类资产市值": to_number(row.get("现金类资产市值")),
            "直投其他已投资产市值": to_number(row.get("其他已投资产市值")),
            "穿透股票资产市值": 0.0,
            "穿透债权资产市值": 0.0,
            "穿透衍生品合约价值": 0.0,
            "穿透衍生品账户权益": 0.0,
            "穿透现金类资产市值": 0.0,
            "穿透其他已投资产市值": 0.0,
            "_seen": set(),
        }

    for row in holding_rows:
        key = (str(row.get("产品名称", "")), str(row.get("基金编码", "")), str(row.get("valuation_date", "")))
        if key not in grouped:
            continue

        dedupe_key = (
            str(row.get("科目代码", "")),
            str(row.get("级别", "")),
            str(row.get("一级科目代码", "")),
            str(row.get("二级科目代码", "")),
            str(row.get("三级科目代码", "")),
            str(row.get("四级科目代码", "")),
            str(row.get("科目名称", "")),
            to_number(row.get("市值")),
        )
        bucket = grouped[key]
        if dedupe_key in bucket["_seen"]:
            continue
        bucket["_seen"].add(dedupe_key)

        if str(row.get("穿透_匹配状态", "")) != "匹配":
            continue

        market_value = to_number(row.get("市值"))
        penetration_nav = to_number(row.get("穿透_资产净值"))
        if abs(penetration_nav) <= 1e-12:
            continue

        weight = market_value / penetration_nav
        bucket["穿透股票资产市值"] += weight * to_number(row.get("穿透_股票资产市值"))
        bucket["穿透债权资产市值"] += weight * to_number(row.get("穿透_债权资产市值"))
        bucket["穿透衍生品合约价值"] += weight * to_number(row.get("穿透_衍生品合约价值"))
        bucket["穿透衍生品账户权益"] += weight * to_number(row.get("穿透_衍生品账户权益"))
        bucket["穿透现金类资产市值"] += weight * to_number(row.get("穿透_现金类资产市值"))
        bucket["穿透其他已投资产市值"] += weight * to_number(row.get("穿透_其他已投资产市值"))

    summary_rows: list[dict[str, object]] = []
    for key in sorted(grouped):
        row = grouped[key]
        row.pop("_seen", None)

        row["股票资产市值"] = row["直投股票资产市值"] + row["穿透股票资产市值"]
        row["债权资产市值"] = row["直投债权资产市值"] + row["穿透债权资产市值"]
        row["衍生品合约价值"] = row["直投衍生品合约价值"] + row["穿透衍生品合约价值"]
        row["衍生品账户权益"] = row["直投衍生品账户权益"] + row["穿透衍生品账户权益"]
        row["现金类资产市值"] = row["直投现金类资产市值"] + row["穿透现金类资产市值"]
        row["其他已投资产市值"] = row["直投其他已投资产市值"] + row["穿透其他已投资产市值"]
        row["五类资产总市值"] = (
            row["股票资产市值"]
            + row["债权资产市值"]
            + row["衍生品合约价值"]
            + row["衍生品账户权益"]
            + row["现金类资产市值"]
            + row["其他已投资产市值"]
        )

        net_assets = to_number(row.get("资产净值"))
        if net_assets:
            row["股票资产市值占比"] = row["股票资产市值"] / net_assets
            row["债权资产市值占比"] = row["债权资产市值"] / net_assets
            row["衍生品合约价值占比"] = row["衍生品合约价值"] / net_assets
            row["衍生品账户权益占比"] = row["衍生品账户权益"] / net_assets
            row["现金类资产市值占比"] = row["现金类资产市值"] / net_assets
            row["其他已投资产市值占比"] = row["其他已投资产市值"] / net_assets
            row["五类资产总市值占比"] = row["五类资产总市值"] / net_assets
        else:
            row["股票资产市值占比"] = ""
            row["债权资产市值占比"] = ""
            row["衍生品合约价值占比"] = ""
            row["衍生品账户权益占比"] = ""
            row["现金类资产市值占比"] = ""
            row["其他已投资产市值占比"] = ""
            row["五类资产总市值占比"] = ""

        summary_rows.append(row)

    return summary_rows


def process_file(
    input_file: Path,
    sheet_name: str | None,
    output_file: Path,
    penetration_code_lookup: dict[str, dict[str, object]],
    penetration_name_lookup: dict[str, dict[str, object]],
) -> tuple[int, int, int, int, int, int]:
    workbook = load_workbook(input_file, data_only=True)
    try:
        if sheet_name:
            if sheet_name not in workbook.sheetnames:
                raise ValueError(f"未找到工作表: {sheet_name}")
            sheet = workbook[sheet_name]
        else:
            sheet = workbook[workbook.sheetnames[0]]

        rows = [tuple(row) for row in sheet.iter_rows(values_only=True)]
    finally:
        workbook.close()

    if not rows:
        raise ValueError("输入工作表为空")

    header = list(rows[0])
    data_rows = rows[1:]
    col = pick_header_indices(header)
    summary_by_group = extract_group_summary(data_rows, col)

    holdings: list[dict[str, object]] = []
    detail_count_by_group: dict[tuple[str, str, str], int] = defaultdict(int)

    penetration_match_count = 0
    penetration_name_match_count = 0
    penetration_target_count = 0
    for row_no, row in enumerate(data_rows, start=2):
        code_text = format_code(row[col["Code"]])
        name_text = normalize_text(row[col["Name"]])
        if not is_detail_row(code_text, name_text):
            continue

        subject_code_info = parse_subject_code(code_text)
        fund_name = normalize_text(row[col["FundName"]])
        valuation_date = normalize_date(row[col["Date"]])
        fund_code = normalize_text(row[col["PMID"]]) if "PMID" in col else ""
        group_key = (fund_name, fund_code, valuation_date)
        summary = summary_by_group.get(group_key, {"资产合计": "", "负债合计": "", "资产净值": ""})
        penetration_join = {f"{PENETRATION_JOIN_PREFIX}{field}": "" for field in PENETRATION_FIELDS}
        penetration_join[f"{PENETRATION_JOIN_PREFIX}匹配状态"] = ""
        penetration_join[f"{PENETRATION_JOIN_PREFIX}匹配方式"] = ""

        is_private_fund_row = (
            subject_code_info["一级科目代码"] == "1109"
            and subject_code_info["三级科目代码"] == "01"
            and bool(subject_code_info["四级科目代码"].strip())
        )
        if is_private_fund_row:
            penetration_target_count += 1
            fund_code_level4 = subject_code_info["四级科目代码"].strip().upper()
            hit = penetration_code_lookup.get(fund_code_level4)
            match_method = ""

            if hit:
                match_method = "编码"
            else:
                for key in build_name_match_keys(name_text):
                    hit = penetration_name_lookup.get(key)
                    if hit:
                        match_method = "产品名称"
                        penetration_name_match_count += 1
                        break

            if hit:
                penetration_match_count += 1
                for field in PENETRATION_FIELDS:
                    penetration_join[f"{PENETRATION_JOIN_PREFIX}{field}"] = hit.get(field, "")
                penetration_join[f"{PENETRATION_JOIN_PREFIX}匹配状态"] = "匹配"
                penetration_join[f"{PENETRATION_JOIN_PREFIX}匹配方式"] = match_method
            else:
                penetration_join[f"{PENETRATION_JOIN_PREFIX}匹配状态"] = "未匹配"

        detail_count_by_group[group_key] += 1
        holding = {
            "产品名称": fund_name,
            "基金编码": fund_code,
            "valuation_date": valuation_date,
            "资产合计": summary["资产合计"],
            "负债合计": summary["负债合计"],
            "资产净值": summary["资产净值"],
            "row_no": row_no,
            "科目代码": code_text,
            "级别": subject_code_info["级别"],
            "一级科目代码": subject_code_info["一级科目代码"],
            "二级科目代码": subject_code_info["二级科目代码"],
            "三级科目代码": subject_code_info["三级科目代码"],
            "四级科目代码": subject_code_info["四级科目代码"],
            "科目名称": name_text,
            "市值": pick_market_value(row, col),
            "市值占比": row[col["NetValueRatio_MV"]],
        }
        holding.update(penetration_join)
        holdings.append(holding)

    fund_rows: list[dict[str, object]] = []
    for key in sorted(summary_by_group):
        fund_name, fund_code, valuation_date = key
        fund_summary = summary_by_group[key]
        fund_rows.append(
            {
                "产品名称": fund_name,
                "基金编码": fund_code,
                "valuation_date": valuation_date,
                "资产合计": fund_summary["资产合计"],
                "负债合计": fund_summary["负债合计"],
                "资产净值": fund_summary["资产净值"],
                "detail_count": detail_count_by_group.get(key, 0),
            }
        )

    summary_rows = build_daily_asset_summary(holdings)

    out_book = Workbook()
    fund_sheet = out_book.active
    fund_sheet.title = "基金信息"
    append_rows(
        fund_sheet,
        ["产品名称", "基金编码", "valuation_date", "资产合计", "负债合计", "资产净值", "detail_count"],
        fund_rows,
    )

    detail_sheet = out_book.create_sheet("持仓明细")
    append_rows(
        detail_sheet,
        [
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
            f"{PENETRATION_JOIN_PREFIX}匹配状态",
            f"{PENETRATION_JOIN_PREFIX}匹配方式",
            *[f"{PENETRATION_JOIN_PREFIX}{field}" for field in PENETRATION_FIELDS],
        ],
        holdings,
    )

    summary_sheet = out_book.create_sheet("基金每日资产汇总")
    append_rows(
        summary_sheet,
        [
            "产品名称",
            "基金编码",
            "valuation_date",
            "股票资产市值",
            "股票资产市值占比",
            "直投股票资产市值",
            "穿透股票资产市值",
            "债权资产市值",
            "债权资产市值占比",
            "直投债权资产市值",
            "穿透债权资产市值",
            "衍生品合约价值",
            "衍生品合约价值占比",
            "衍生品账户权益",
            "衍生品账户权益占比",
            "直投衍生品合约价值",
            "穿透衍生品合约价值",
            "直投衍生品账户权益",
            "穿透衍生品账户权益",
            "现金类资产市值",
            "现金类资产市值占比",
            "直投现金类资产市值",
            "穿透现金类资产市值",
            "其他已投资产市值",
            "其他已投资产市值占比",
            "直投其他已投资产市值",
            "穿透其他已投资产市值",
            "五类资产总市值",
            "五类资产总市值占比",
            "资产合计",
            "负债合计",
            "资产净值",
        ],
        summary_rows,
    )

    output_file.parent.mkdir(parents=True, exist_ok=True)
    out_book.save(output_file)
    return (
        len(fund_rows),
        len(holdings),
        len(summary_rows),
        penetration_match_count,
        penetration_name_match_count,
        penetration_target_count,
    )


def main() -> int:
    parser = argparse.ArgumentParser(description="处理已解析的 FOF 估值明细表，生成 1-4 级科目及股票/债权/衍生品汇总。")
    parser.add_argument("--input", default="自主管理基金估值表20260227.xlsx", help="输入 Excel 文件路径。")
    parser.add_argument("--sheet", default=None, help="输入工作表名称，默认使用第一个工作表。")
    parser.add_argument("--output", default=None, help="输出 Excel 文件路径，默认在输入文件名后追加 _科目分级汇总。")
    parser.add_argument(
        "--penetration-file",
        default="fund_level3_extracted.xlsx",
        help="穿透来源文件路径，默认 ./fund_level3_extracted.xlsx。",
    )
    parser.add_argument(
        "--penetration-sheet",
        default=PENETRATION_SOURCE_SHEET,
        help=f"穿透来源工作表名称，默认 {PENETRATION_SOURCE_SHEET}。",
    )
    args = parser.parse_args()

    input_file = Path(args.input).expanduser()
    if not input_file.is_absolute():
        input_file = Path.cwd() / input_file
    if not input_file.exists():
        raise FileNotFoundError(f"输入文件不存在: {input_file}")

    if args.output:
        output_file = Path(args.output).expanduser()
        if not output_file.is_absolute():
            output_file = Path.cwd() / output_file
    else:
        output_file = input_file.with_name(f"{input_file.stem}_科目分级汇总.xlsx")

    penetration_file = Path(args.penetration_file).expanduser()
    if not penetration_file.is_absolute():
        penetration_file = Path.cwd() / penetration_file
    penetration_code_lookup, penetration_name_lookup = load_penetration_lookup(penetration_file, args.penetration_sheet)

    (
        fund_count,
        holding_count,
        summary_count,
        penetration_match_count,
        penetration_name_match_count,
        penetration_target_count,
    ) = process_file(input_file, args.sheet, output_file, penetration_code_lookup, penetration_name_lookup)
    print(f"输入文件: {input_file}")
    print(f"输出文件: {output_file}")
    print(f"穿透来源: {penetration_file}#{args.penetration_sheet}")
    print(f"基金数: {fund_count}")
    print(f"持仓明细行数: {holding_count}")
    print(f"资产汇总行数: {summary_count}")
    print(f"私募基金持仓穿透目标行数: {penetration_target_count}")
    print(
        f"私募基金持仓穿透匹配行数: {penetration_match_count} "
        f"(其中产品名称匹配 {penetration_name_match_count} 行)"
    )
    print(f"私募基金持仓穿透未匹配行数: {penetration_target_count - penetration_match_count}")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as exc:  # noqa: BLE001
        print(f"执行失败: {exc}", file=sys.stderr)
        raise
