# -*- coding: utf-8 -*-
"""
风险教育型日报 · 多市场数据抓取模块。

覆盖：
- A股：主要指数、市场活跃度、指数历史（AKShare / 新浪财经 / 乐咕乐股）
- 贵金属期货：COMEX 黄金白银、上期所沪金沪银主连（AKShare / 新浪财经）
- 加密永续合约：BTC / ETH / SOL USDT-M（Binance 公开行情接口）

设计原则（对应金融红线）：
1. 所有数字来自实时接口，不写死、不估计。
2. 抓不到就留空并在 errors 里说明，绝不用假数据填充。
3. 每个数据块带来源与抓取时间，供提示词标注。
4. 涨跌幅来自行情接口本身；任何脚本自行计算的字段都显式标注"计算值"与公式。
5. 国内接口直连（清代理环境变量），境外接口显式走本机 Clash 代理，互不干扰。
"""
import json
import sys
import io
import os
import urllib.request
import urllib.error
from datetime import datetime, timezone, timedelta

# Windows 控制台中文输出兜底
if sys.stdout.encoding and sys.stdout.encoding.lower() != "utf-8":
    try:
        sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8", errors="replace")
    except Exception:
        pass

# AKShare 抓国内数据源（新浪/乐咕/东财）必须直连，否则会被会话级代理干扰。
# 境外接口（Binance）不走环境变量，改用显式 ProxyHandler，见 _http_json()。
for _k in ("HTTP_PROXY", "HTTPS_PROXY", "http_proxy", "https_proxy",
           "ALL_PROXY", "all_proxy"):
    os.environ.pop(_k, None)

CST = timezone(timedelta(hours=8))
PROXY_URL = os.environ.get("CLASH_PROXY", "http://127.0.0.1:7890")
BINANCE_FAPI = "https://fapi.binance.com/fapi/v1"

# 关注的宽基指数
INDEX_WHITELIST = ["上证指数", "深证成指", "创业板指", "科创50", "沪深300", "中证500"]

# 贵金属：新浪外盘连续合约代码 -> 中文名
METAL_FOREIGN = {"GC": "COMEX黄金", "SI": "COMEX白银"}
# 贵金属：新浪国内主连代码 -> 中文名
METAL_DOMESTIC = {"AU0": "沪金主连", "AG0": "沪银主连"}
# 加密永续：Binance USDT-M 合约 -> 中文名
CRYPTO_SYMBOLS = {"BTCUSDT": "BTC 永续", "ETHUSDT": "ETH 永续", "SOLUSDT": "SOL 永续"}


def _now():
    return datetime.now(CST).strftime("%Y-%m-%d %H:%M:%S")


def _rows_from_df(df):
    """从指数行情 DataFrame 中提取白名单指数，返回 (rows, errors)。"""
    errors = []
    rows = []
    name_col = next((c for c in ["名称", "指数名称", "指数简称"] if c in df.columns), None)
    if name_col is None:
        return rows, ["指数行情列名无法识别，实际列：" + str(list(df.columns)[:12])]
    for _, r in df.iterrows():
        if str(r[name_col]).strip() not in INDEX_WHITELIST:
            continue
        item = {"名称": str(r[name_col]).strip()}
        for src in ["最新价", "涨跌幅", "涨跌额", "成交量", "成交额",
                    "振幅", "今开", "最高", "最低", "昨收"]:
            if src in df.columns:
                v = r[src]
                try:
                    # 统一走 _num()：pandas NaN / 空串 / None 一律转 None，
                    # 避免 json.dumps 写出非法的 NaN 字面量
                    item[src] = _num(v, 4)
                except (ValueError, TypeError):
                    item[src] = None
        rows.append(item)
    if not rows:
        errors.append("指数白名单无匹配，接口返回行数：" + str(len(df)))
    return rows, errors


def fetch_indices(ak):
    """抓取主要指数当日行情。主用新浪（稳定），不碰东方财富 push2（易限流）。

    限流处理原则：一旦触发限流，不做任何重试（重试会延长封禁），
    下次定时任务自然重跑即可。返回 (rows, errors, 来源说明)。
    """
    errors = []
    # 新浪接口：无 symbol 参数，一次返回全部指数
    try:
        df = ak.index_zh_spot_sina()
        rows, errs = _rows_from_df(df)
        if rows:
            # 新浪接口无振幅列，用 (最高-最低)/昨收 自行计算，标注为计算值
            for it in rows:
                try:
                    if it.get("最高") and it.get("最低") and it.get("昨收"):
                        it["振幅"] = round((it["最高"] - it["最低"]) / it["昨收"] * 100, 2)
                        it["振幅_来源"] = "由最高/最低/昨收计算"
                except Exception:
                    pass
            return rows, errs, "新浪财经（index_zh_spot_sina）"
        errors += errs
    except Exception as e:
        msg = repr(e)
        if "RateLimit" in msg or "限流" in msg or "断开" in msg:
            errors.append("新浪指数接口异常：" + msg[:160])
        else:
            errors.append("新浪指数接口失败：" + msg[:160])
    # 新浪不可用时不 fallback 到东财 push2（避免限流），留空交给上层"暂不展开"
    return [], errors, None


def fetch_market_activity(ak):
    """抓取市场涨跌家数、涨停跌停等（乐咕乐股口径）。"""
    try:
        df = ak.stock_market_activity_legu()
        out = {}
        for _, r in df.iterrows():
            k = str(r.iloc[0]).strip()
            v = r.iloc[1]
            try:
                out[k] = int(float(v)) if str(v) not in ("", "None") else None
            except (ValueError, TypeError):
                out[k] = str(v)
        return out, []
    except Exception as e:
        return {}, ["市场活跃度抓取失败：" + repr(e)[:200]]


def fetch_index_history(ak, symbol="sh000001"):
    """抓取上证指数近 N 日历史，用于幸存者偏差/长期视角栏目（可选）。"""
    try:
        df = ak.index_zh_daily_sina(symbol=symbol)
        if df is None or df.empty:
            return {}, ["指数历史为空"]
        tail = df.tail(30)
        first = tail.iloc[0]
        last = tail.iloc[-1]
        try:
            change_pct = round((float(last["close"]) / float(first["close"]) - 1) * 100, 2)
        except Exception:
            change_pct = None
        return {
            "区间起始": str(first.get("date", ""))[:10],
            "区间结束": str(last.get("date", ""))[:10],
            "区间涨跌幅%": change_pct,
            "说明": "近30个交易日区间涨跌幅，非预测",
        }, []
    except Exception as e:
        return {}, ["指数历史抓取失败：" + repr(e)[:200]]


def _num(v, digits=6):
    """安全转 float；pandas NaN / 空值一律返回 None，绝不填 0。"""
    try:
        if v is None or str(v).strip() in ("", "nan", "NaN", "None", "null"):
            return None
        f = float(v)
        return int(f) if digits == 0 else round(f, digits)
    except (ValueError, TypeError):
        return None


def _http_json(url, timeout=15):
    """抓境外公开接口：显式走本机 Clash 代理，不受环境变量影响。"""
    opener = urllib.request.build_opener(
        urllib.request.ProxyHandler({"http": PROXY_URL, "https": PROXY_URL})
    )
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
    with opener.open(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def _ms_to_cst(ms):
    """毫秒时间戳 -> 北京时间字符串。"""
    try:
        return datetime.fromtimestamp(int(ms) / 1000, CST).strftime("%Y-%m-%d %H:%M:%S")
    except Exception:
        return None


def fetch_metal_futures(ak):
    """贵金属期货：COMEX 黄金/白银连续合约 + 上期所沪金/沪银主连。

    外盘取实时快照；国内主连取日线（含成交量、持仓量）。
    所有涨跌幅/振幅若为脚本计算，均显式标注公式，供提示词据实引用。
    """
    errors = []
    foreign, domestic = [], []

    for code, name in METAL_FOREIGN.items():
        try:
            df = ak.futures_foreign_realtime_sina(symbol=code)
            if df is None or df.empty:
                errors.append(name + " 实时行情为空")
                continue
            r = df.iloc[0]
            item = {
                "名称": name,
                "合约代码": code,
                "最新价": _num(r.get("最新价")),
                "涨跌幅%": _num(r.get("涨跌幅"), 4),
                "涨跌额": _num(r.get("涨跌额")),
                "开盘价": _num(r.get("开盘价")),
                "最高价": _num(r.get("最高价")),
                "最低价": _num(r.get("最低价")),
                "昨日结算价": _num(r.get("昨日结算价")),
                "行情时间": str(r.get("行情时间", "")),
                "日期": str(r.get("日期", "")),
            }
            hi, lo, pre = item["最高价"], item["最低价"], item["昨日结算价"]
            if hi is not None and lo is not None and pre:
                item["振幅%"] = round((hi - lo) / pre * 100, 2)
                item["振幅_来源"] = "计算值：(最高价-最低价)/昨日结算价×100"
            foreign.append(item)
        except Exception as e:
            errors.append(name + " 抓取失败：" + repr(e)[:160])

    end = datetime.now(CST).strftime("%Y%m%d")
    start = (datetime.now(CST) - timedelta(days=45)).strftime("%Y%m%d")
    for code, name in METAL_DOMESTIC.items():
        try:
            df = ak.futures_main_sina(symbol=code, start_date=start, end_date=end)
            if df is None or df.empty:
                errors.append(name + " 日线为空")
                continue
            last = df.iloc[-1]
            prev = df.iloc[-2] if len(df) >= 2 else None
            item = {
                "名称": name,
                "合约代码": code,
                "日期": str(last.get("日期", ""))[:10],
                "收盘价": _num(last.get("收盘价")),
                "开盘价": _num(last.get("开盘价")),
                "最高价": _num(last.get("最高价")),
                "最低价": _num(last.get("最低价")),
                "成交量": _num(last.get("成交量"), 0),
                "持仓量": _num(last.get("持仓量"), 0),
                "动态结算价": _num(last.get("动态结算价")),
            }
            cur = item["收盘价"]
            if prev is not None:
                pre_close = _num(prev.get("收盘价"))
                if cur is not None and pre_close:
                    item["涨跌幅%"] = round((cur / pre_close - 1) * 100, 2)
                    item["涨跌幅_来源"] = "计算值：本日收盘价/上一交易日收盘价-1"
            hi, lo, op = item["最高价"], item["最低价"], item["开盘价"]
            if hi is not None and lo is not None and op:
                item["振幅%"] = round((hi - lo) / op * 100, 2)
                item["振幅_来源"] = "计算值：(最高价-最低价)/开盘价×100"
            domestic.append(item)
        except Exception as e:
            errors.append(name + " 抓取失败：" + repr(e)[:160])

    return {
        "外盘连续": foreign,
        "国内主连": domestic,
        "来源": "新浪财经（AKShare futures_foreign_realtime_sina / futures_main_sina）",
        "口径说明": "外盘为实时快照，国内为主连日线；主连非单一可交易合约，仅作连续价格观察",
    }, errors


def fetch_crypto_futures():
    """BTC / ETH / SOL USDT-M 永续合约公开行情。

    字段全部来自 Binance fapi：24h ticker、premiumIndex（资金费率）、openInterest。
    资金费率、未平仓量是期货特有字段，用于揭示杠杆持仓的持续成本，不是交易指引。
    """
    errors, rows = [], []
    for sym, name in CRYPTO_SYMBOLS.items():
        item = {"名称": name, "合约代码": sym}
        try:
            t = _http_json(BINANCE_FAPI + "/ticker/24hr?symbol=" + sym)
            item.update({
                "最新价": _num(t.get("lastPrice")),
                "24h涨跌幅%": _num(t.get("priceChangePercent"), 4),
                "24h涨跌额": _num(t.get("priceChange")),
                "24h开盘价": _num(t.get("openPrice")),
                "24h最高价": _num(t.get("highPrice")),
                "24h最低价": _num(t.get("lowPrice")),
                "24h成交额_USDT": _num(t.get("quoteVolume"), 2),
                "24h成交量_基础币": _num(t.get("volume"), 2),
                "行情截止时间_北京": _ms_to_cst(t.get("closeTime")),
            })
            hi, lo, op = item["24h最高价"], item["24h最低价"], item["24h开盘价"]
            if hi is not None and lo is not None and op:
                item["24h振幅%"] = round((hi - lo) / op * 100, 2)
                item["振幅_来源"] = "计算值：(24h最高价-24h最低价)/24h开盘价×100"
        except Exception as e:
            errors.append(name + " 24h行情抓取失败：" + repr(e)[:140])

        try:
            p = _http_json(BINANCE_FAPI + "/premiumIndex?symbol=" + sym)
            item["最新资金费率"] = _num(p.get("lastFundingRate"), 8)
            item["资金费率口径"] = "当期结算费率（小数），非年化；由交易所按固定周期结算"
            item["标记价格"] = _num(p.get("markPrice"))
            item["下次结算时间_北京"] = _ms_to_cst(p.get("nextFundingTime"))
        except Exception as e:
            errors.append(name + " 资金费率抓取失败：" + repr(e)[:140])

        try:
            o = _http_json(BINANCE_FAPI + "/openInterest?symbol=" + sym)
            item["未平仓量_基础币"] = _num(o.get("openInterest"), 2)
            item["未平仓量口径"] = "合约张数按基础币计，非名义价值、非金额"
        except Exception as e:
            errors.append(name + " 未平仓量抓取失败：" + repr(e)[:140])

        # 至少拿到价格才算有效记录
        if item.get("最新价") is not None:
            rows.append(item)

    if not rows:
        errors.append("加密合约全部抓取失败；常见原因：Clash 未开启、7890 端口变化或境外接口不可达")
    return {
        "合约": rows,
        "来源": "Binance USDT-M 永续合约公开行情接口（fapi.binance.com），经本机 Clash 代理抓取",
        "口径说明": (
            "USDT-M 永续合约为带杠杆的衍生品，24 小时连续交易；"
            "此处仅为行情与持仓成本记录，不构成任何参与指引。"
            "资金费率与未平仓量为交易所公开字段，抓取时点见每条的行情截止时间。"
        ),
    }, errors


def main():
    out_path = None
    if len(sys.argv) > 1:
        out_path = sys.argv[1]

    try:
        import akshare as ak
    except ImportError:
        payload = {"状态": "ERROR", "错误": ["AKShare 未安装，请先执行 pip install akshare"]}
        print(json.dumps(payload, ensure_ascii=False, indent=2))
        sys.exit(1)

    result = {
        "抓取时间_北京": _now(),
        "数据源": "AKShare（新浪财经 / 乐咕乐股）+ Binance 公开行情接口",
        "交易状态说明": (
            "A股与国内期货为当日收盘/最新快照；外盘贵金属与加密合约为 24 小时连续交易，"
            "数值代表抓取瞬间，不是收盘价。脚本只抓接口返回的最新数据，不做交易状态推断。"
        ),
        "指数行情": {},
        "指数行情来源": None,
        "市场活跃度": {},
        "指数历史参考": {},
        "贵金属期货": {},
        "加密永续合约": {},
        "错误": [],
    }

    idx, e1, idx_src = fetch_indices(ak)
    act, e2 = fetch_market_activity(ak)
    hist, e3 = fetch_index_history(ak)
    metal, e4 = fetch_metal_futures(ak)
    crypto, e5 = fetch_crypto_futures()

    result["指数行情"] = idx
    result["指数行情来源"] = idx_src
    result["市场活跃度"] = act
    result["指数历史参考"] = hist
    result["贵金属期货"] = metal
    result["加密永续合约"] = crypto
    result["错误"] = e1 + e2 + e3 + e4 + e5
    result["状态"] = "OK" if (idx or act or metal.get("外盘连续")
                              or metal.get("国内主连") or crypto.get("合约")) else "EMPTY"

    text = json.dumps(result, ensure_ascii=False, indent=2)
    if out_path:
        with open(out_path, "w", encoding="utf-8") as f:
            f.write(text)
        print("已写入:", out_path)
        print("状态:", result["状态"],
              "| 指数:", len(idx),
              "| 贵金属外盘:", len(metal.get("外盘连续") or []),
              "| 贵金属主连:", len(metal.get("国内主连") or []),
              "| 加密合约:", len(crypto.get("合约") or []))
        if result["错误"]:
            print("错误/缺口:", result["错误"])
    else:
        print(text)


if __name__ == "__main__":
    main()
