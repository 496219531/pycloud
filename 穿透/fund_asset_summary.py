from __future__ import annotations

"""基金每日资产汇总口径（统一维护）。

本模块提供 `build_daily_asset_summary`，按 (产品名称, 基金编码, valuation_date) 分组归集市值。

当前规则：
1. 明细去重：
   使用科目代码/级别/各级科目代码/科目名称/市值作为去重键，同一基金同日重复行仅计一次。
2. 股票资产市值：
   - 科目代码=1102（直接代码命中）
   - 或 一级=1105 且 二级=02/03 且 三级=01 且 四级为空
   - 另外，若命中“现金类新增国债4级规则”，则从股票资产中扣减该部分市值
3. 债权资产市值：
   - 科目代码=1202（直接代码命中）
   - 或 一级=1105 且 二级=21 且 三级=01 且 四级为空
4. 衍生品合约价值：
   - 一级=3102 且 三级=01 且 四级为空，按市值绝对值求和
5. 现金类资产市值：
   - 原规则：科目代码=1002，或（四级为空且一级=1002）
   - 新增规则：级别=2级 且 一级=1031，且科目名称包含“证券”且不包含“收益互换”
   - 新增规则：4级（四级非空）且 一级=1105、二级=03、三级=01，且科目名称包含“国债”
6. 衍生品账户权益：
   - 先取科目代码=1031和1021的市值和
   - 再减去“现金类新增规则”命中的市值和
7. 其他已投资产市值：
   - 科目代码=1203/1207/1221/3003
   - 或（四级为空且一级=1203/1207/1221/3003）
8. 各类占比：
   - 占比=对应资产市值 / 资产净值；若资产净值为空或0，则占比留空。
"""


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


def build_daily_asset_summary(holding_rows: list[dict[str, object]]) -> list[dict[str, object]]:
    grouped: dict[tuple[str, str, str], dict[str, object]] = {}
    cash_codes = {"1002"}
    other_invested_codes = {"1203", "1207", "1221", "3003"}
    for row in holding_rows:
        group_key = (
            str(row.get("产品名称", "")),
            str(row.get("基金编码", "")),
            str(row.get("valuation_date", "")),
        )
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

        if group_key not in grouped:
            grouped[group_key] = {
                "产品名称": row.get("产品名称", ""),
                "基金编码": row.get("基金编码", ""),
                "valuation_date": row.get("valuation_date", ""),
                "资产合计": row.get("资产合计", ""),
                "负债合计": row.get("负债合计", ""),
                "资产净值": row.get("资产净值", ""),
                "股票资产市值": 0.0,
                "债权资产市值": 0.0,
                "衍生品合约价值": 0.0,
                "衍生品账户权益": 0.0,
                "现金类资产市值": 0.0,
                "其他已投资产市值": 0.0,
                "_cash_added_from_1031_level2": 0.0,
                "_seen": set(),
            }

        bucket = grouped[group_key]
        if dedupe_key in bucket["_seen"]:
            continue
        bucket["_seen"].add(dedupe_key)

        code = str(row.get("科目代码", ""))
        code_no_dots = code.replace(".", "").strip()
        level1 = str(row.get("一级科目代码", "")).strip()
        level2 = str(row.get("二级科目代码", "")).strip()
        level3 = str(row.get("三级科目代码", "")).strip()
        level4 = str(row.get("四级科目代码", "")).strip()
        level = str(row.get("级别", "")).strip()
        subject_name = str(row.get("科目名称", "")).strip()
        market_value = to_number(row.get("市值"))

        level2_norm = level2.lstrip("0") or "0"
        level3_norm = level3.lstrip("0") or "0"
        is_level4_empty = level4 == ""
        is_stock_by_1105 = (
            level1 == "1105"
            and (level2 in {"02", "03"} or level2_norm in {"2", "3"})
            and (level3 == "01" or level3_norm == "1")
            and is_level4_empty
        )
        is_bond_by_1105 = (
            level1 == "1105"
            and (level2 == "21" or level2_norm == "21")
            and (level3 == "01" or level3_norm == "1")
            and is_level4_empty
        )
        is_derivative_contract_value = (
            level1 == "3102"
            and (level3 == "01" or level3_norm == "1")
            and is_level4_empty
        )
        is_cash_added_1031_level2 = (
            level == "2级"
            and level1 == "1031"
            and ("证券" in subject_name or "券商" in subject_name)
            and "收益互换" not in subject_name
        )
        is_cash_added_1105_0301_level4_govbond = (
            (level == "4级" or level4 != "")
            and level1 == "1105"
            and (level2 == "03" or level2_norm == "3")
            and (level3 == "01" or level3_norm == "1")
            and "国债" in subject_name
        )

        if code_no_dots == "1102" or is_stock_by_1105:
            bucket["股票资产市值"] += market_value

        if code_no_dots == "1202" or is_bond_by_1105:
            bucket["债权资产市值"] += market_value

        if is_derivative_contract_value:
            bucket["衍生品合约价值"] += abs(market_value)

        if code_no_dots in ("1031", "1021"):
            bucket["衍生品账户权益"] += market_value

        if is_cash_added_1031_level2:
            bucket["现金类资产市值"] += market_value
            bucket["_cash_added_from_1031_level2"] += market_value

        if is_cash_added_1105_0301_level4_govbond:
            bucket["现金类资产市值"] += market_value
            bucket["股票资产市值"] -= market_value

        if code_no_dots in cash_codes :
            bucket["现金类资产市值"] += market_value

        if code_no_dots in other_invested_codes :
            bucket["其他已投资产市值"] += market_value

    summary_rows: list[dict[str, object]] = []
    for key in sorted(grouped):
        row = grouped[key]
        row.pop("_seen", None)
        row["衍生品账户权益"] = row["衍生品账户权益"] - row.pop("_cash_added_from_1031_level2", 0.0)
        net_assets = to_number(row.get("资产净值"))
        if net_assets:
            row["股票资产市值占比"] = row["股票资产市值"] / net_assets
            row["债权资产市值占比"] = row["债权资产市值"] / net_assets
            row["衍生品合约价值占比"] = row["衍生品合约价值"] / net_assets
            row["衍生品账户权益占比"] = row["衍生品账户权益"] / net_assets
            row["现金类资产市值占比"] = row["现金类资产市值"] / net_assets
            row["其他已投资产市值占比"] = row["其他已投资产市值"] / net_assets
        else:
            row["股票资产市值占比"] = ""
            row["债权资产市值占比"] = ""
            row["衍生品合约价值占比"] = ""
            row["衍生品账户权益占比"] = ""
            row["现金类资产市值占比"] = ""
            row["其他已投资产市值占比"] = ""
        summary_rows.append(row)

    return summary_rows
