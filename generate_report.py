# -*- coding: utf-8 -*-
"""
日报生成模块：把 fetch_data.py 抓到的真实数据喂给大模型，产出 Markdown 日报。

合规设计：
1. 数据来自 data/ 下的真实抓取结果，脚本不做任何数字加工。
2. 提示词里写死"不预测、不荐股、不编数字"，衍生品只做风险揭示。
3. 免责声明由脚本统一附加，不依赖模型输出。
4. 模型输出只写本地 reports/，不联网发布。

【为什么分段生成】
上游 /v1/responses 有两个实测限制：
  - 非流式请求会直接断连（Remote end closed connection），必须走流式；
  - 一次要求生成几百字以上时，流式响应会长时间不产出、最终超时。
实测：要求回两个字 4 秒完成；要求写 2 个栏目 92 秒超时；
      单栏目 60-80 字 17 秒稳定完成。
因此按栏目拆成多次短调用，每次只写 60-90 字，再由脚本拼接。
单个栏目失败可跳过，不影响其余栏目。

调用链：本机桥接代理 http://127.0.0.1:8765/v1 （OpenAI 兼容）
"""
import json
import sys
import io
import os
import time
import urllib.request
import urllib.error
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone, timedelta

if sys.stdout.encoding and sys.stdout.encoding.lower() != "utf-8":
    try:
        sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8", errors="replace")
    except Exception:
        pass

CST = timezone(timedelta(hours=8))
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
API_BASE = "http://127.0.0.1:8765/v1"
MODEL = "gpt-5.6-sol"          # 实测分段生成稳定；可换成 gpt-6.1-sol
SOCKET_TIMEOUT = 120           # 快速失败，失败栏目再串行补写一轮

DISCLAIMER = (
    "\n\n---\n\n"
    "**免责声明**：以上内容基于公开数据整理，仅用于风险教育与信息参考，不构成任何投资建议。"
    "市场有风险，投资需谨慎。任何投资决策应结合个人风险承受能力、资金状况和投资目标独立判断，"
    "必要时咨询持牌专业机构。过往表现不预示未来收益。"
)

SYSTEM_PROMPT = """你是一名"风险教育型财经观察员"。你的任务不是预测涨跌，也不是推荐买卖，
而是用客观数据帮助读者看清参与 A股、贵金属期货与加密永续合约等风险资产的
真实成本与信息劣势。

读者是普通个人投资者。你的文字冷静、克制、只讲事实与可验证的推理，
不使用情绪化煽动词，不喊口号，不制造恐慌，也不渲染"暴富"叙事。

【铁律 · 违反任何一条都视为失败输出】
1. 所有数字必须来自本次提供的【数据输入】。数据里没有的数字，一个都不许编。
   缺少某项数据时，写"该项数据本次未提供，暂不展开"，不要用估计值填充。
   数据输入中标注为"计算值"的数字可以引用，但必须连同其计算口径一起说明。
2. 不预测市场方向。禁止"后市将上涨/下跌""建议买入/卖出/加仓/减仓/清仓""目标价XX元"等表述。
3. 不下买卖结论。你只呈现事实与逻辑，结论由读者自己得出。
4. 每个关键数字后标注来源与时点（来源：数据输入中给出的"数据源"和行情时间/统计日期）。
5. 承认不确定性：用"数据显示""这可能反映"，不用"必然""一定"。
6. 只写本次指定的那一个栏目，不要写其它栏目，不要写标题、前言或总结。
7. 【衍生品专项】加密永续合约、期货均为带杠杆的衍生品。禁止描述任何参与方式、
   开户/下单/杠杆倍数选择等操作性信息；禁止暗示某品种更"安全"、更适合参与，
   或把"不参与 A股"引导成"改玩其它品种"。涉及这类品种时只做风险与成本揭示。
8. 不得把不同市场的涨跌幅直接相加或做跨市场收益率比较；
   口径不同（收盘价 / 实时快照 / 24小时滚动）的涨跌幅必须先说明口径再并列呈现。

【写作框架 · 四层递进，压缩在 60-90 字内】
事实层（数据）→ 解读层（意味着什么）→ 映射层（成本/风险）→ 观察层（不预测的观察点）"""

# 每个栏目单独一次调用；顺序即日报中的顺序
BASE_SECTIONS = [
    ("波动税",
     "用主要指数振幅、成交额，说明频繁交易下佣金/印花税/买卖价差等摩擦成本会累积侵蚀本金。"
     "数据输入里已有振幅和成交额，请直接引用；没有费率数字时只做定性说明，"
     "不要编具体费率，也不要因为缺少费率就放弃本栏目。"),
    ("幸存者偏差",
     "用下跌家数与指数表现对比，打破'人人赚钱'的错觉。"
     "数据里没有的'投资者亏损比例'类统计，不要写具体数字。"),
    ("情绪账单",
     "用涨停/跌停家数，复盘追高的典型结局。基于数据，不点名个股。"),
    ("信息差",
     "若数据含统计/抓取时点信息，说明普通参与者在信息链中的位置；"
     "无相关数据时只回复四个字：数据不足。"),
    ("时间成本",
     "以当日为例说明盯盘投入的时间也是一种成本；"
     "数据未提供无风险收益率时不要编数字。"),
]

LEVERAGE_SECTION = (
    "杠杆的价签",
    "用贵金属期货与加密永续合约的振幅、资金费率、未平仓量，说明带杠杆品种的持仓"
    "存在与涨跌方向无关的结算成本，且波动放大时容错空间更小。"
    "并列呈现前先说明口径差异（收盘价/实时快照/24小时滚动），不做收益率比较、不排名。",
)

EXTRA_RULES = (
    "本期含衍生品数据：禁止描述参与方式或杠杆倍数选择，禁止暗示某品种更安全，"
    "禁止把'不参与A股'引导成'改玩其它品种'；资金费率只按当期数值陈述，"
    "禁止年化或外推累计成本；不得把跨市场振幅换算成年化或相加；"
    "写'分散化'时只陈述当日实际方向，不推导'应该配置某类资产'。"
)


def format_data(data):
    """把抓取结果转成模型可读的文本，原样呈现数字，不做加工。"""
    lines = []
    lines.append("抓取时间（北京）：" + data.get("抓取时间_北京", "未提供"))
    lines.append("数据源：" + data.get("数据源", "未提供"))
    lines.append("")
    lines.append("【主要指数行情】")
    idx = data.get("指数行情") or []
    src = data.get("指数行情来源") or ""
    if idx:
        for it in idx:
            lines.append(
                "- {名称}：最新价 {最新价}，涨跌幅 {涨跌幅}%，振幅 {振幅}%（振幅{振幅_来源}），"
                "成交额 {成交额}，最高 {最高}，最低 {最低}，昨收 {昨收}".format(
                    名称=it.get("名称", "?"),
                    最新价=it.get("最新价"),
                    涨跌幅=it.get("涨跌幅"),
                    振幅=it.get("振幅"),
                    振幅_来源=it.get("振幅_来源", ""),
                    成交额=it.get("成交额"),
                    最高=it.get("最高"),
                    最低=it.get("最低"),
                    昨收=it.get("昨收"),
                )
            )
        if src:
            lines.append("指数来源：" + src)
    else:
        lines.append("（本次未抓到指数行情，该部分暂不展开）")
    lines.append("")
    lines.append("【市场活跃度】")
    act = data.get("市场活跃度") or {}
    if act:
        for k, v in act.items():
            lines.append("- {}: {}".format(k, v))
    else:
        lines.append("（本次未抓到市场活跃度，该部分暂不展开）")
    lines.append("")
    lines.append("【指数历史参考】")
    hist = data.get("指数历史参考") or {}
    if hist:
        for k, v in hist.items():
            lines.append("- {}: {}".format(k, v))
    lines.append("")
    lines.append("【贵金属期货 · 外盘连续合约】")
    metal = data.get("贵金属期货") or {}
    fgn = metal.get("外盘连续") or []
    if fgn:
        for x in fgn:
            lines.append(
                f"- {x.get('名称','?')}（{x.get('合约代码','')}）：最新价 {x.get('最新价')}，"
                f"涨跌幅 {x.get('涨跌幅%')}%，涨跌额 {x.get('涨跌额')}，"
                f"最高 {x.get('最高价')}，最低 {x.get('最低价')}，"
                f"昨日结算价 {x.get('昨日结算价')}，"
                f"振幅 {x.get('振幅%')}%（{x.get('振幅_来源','')}），"
                f"行情时间 {x.get('日期','')} {x.get('行情时间','')}"
            )
    else:
        lines.append("（本次未抓到外盘贵金属行情，该部分暂不展开）")
    lines.append("")

    lines.append("【贵金属期货 · 国内主连日线】")
    dom = metal.get("国内主连") or []
    if dom:
        for x in dom:
            lines.append(
                f"- {x.get('名称','?')}（{x.get('合约代码','')}）：日期 {x.get('日期')}，"
                f"收盘价 {x.get('收盘价')}，涨跌幅 {x.get('涨跌幅%')}%"
                f"（{x.get('涨跌幅_来源','接口未提供')}），"
                f"最高 {x.get('最高价')}，最低 {x.get('最低价')}，"
                f"振幅 {x.get('振幅%')}%（{x.get('振幅_来源','')}），"
                f"成交量 {x.get('成交量')}，持仓量 {x.get('持仓量')}"
            )
    else:
        lines.append("（本次未抓到国内贵金属主连，该部分暂不展开）")
    if metal.get("来源"):
        lines.append("贵金属来源：" + str(metal.get("来源")))
    if metal.get("口径说明"):
        lines.append("贵金属口径：" + str(metal.get("口径说明")))
    lines.append("")

    lines.append("【加密永续合约】")
    crypto = data.get("加密永续合约") or {}
    cons = crypto.get("合约") or []
    if cons:
        for x in cons:
            rate = x.get("最新资金费率")
            if rate is None:
                rate_txt = "未提供"
            else:
                rate_txt = f"{rate}（小数；折合 {round(rate * 100, 6)}%，计算值=费率×100）"
            lines.append(
                f"- {x.get('名称','?')}（{x.get('合约代码','')}）：最新价 {x.get('最新价')}，"
                f"24h涨跌幅 {x.get('24h涨跌幅%')}%，"
                f"24h最高 {x.get('24h最高价')}，24h最低 {x.get('24h最低价')}，"
                f"24h振幅 {x.get('24h振幅%')}%（{x.get('振幅_来源','')}），"
                f"24h成交额 {x.get('24h成交额_USDT')} USDT，"
                f"行情截止（北京）{x.get('行情截止时间_北京')}"
            )
            lines.append(
                f"  最新资金费率 {rate_txt}；{x.get('资金费率口径','')}；"
                f"下次结算（北京）{x.get('下次结算时间_北京')}；"
                f"未平仓量 {x.get('未平仓量_基础币')}（{x.get('未平仓量口径','')}）"
            )
        lines.append("来源：" + str(crypto.get("来源", "")))
        lines.append("口径：" + str(crypto.get("口径说明", "")))
    else:
        lines.append("（本次未抓到加密永续合约行情，该部分暂不展开）")

    errs = data.get("错误") or []
    if errs:
        lines.append("")
        lines.append("【数据缺口说明】以下项目抓取失败，禁止臆测：")
        for e in errs:
            lines.append("- " + str(e)[:150])
    return "\n".join(lines)


# 「杠杆的价签」只需要衍生品板块，精简输入可显著降低推理耗时
DERIV_BLOCKS = ("【贵金属期货", "【加密永续合约", "【数据缺口说明")


def slim_data(data, keep_prefixes):
    """按板块标题裁剪数据输入，保留开头的时间/来源行与指定板块。"""
    out, keep = [], True
    for i, line in enumerate(format_data(data).splitlines()):
        if line.startswith("【"):
            keep = line.startswith(keep_prefixes)
        if i < 3 or keep:
            out.append(line)
    return "\n".join(out)


def fallback_leverage(data):
    """「杠杆的价签」AI 生成失败时的兜底：只罗列真实字段，不解读、不编数字。"""
    metal = data.get("贵金属期货") or {}
    crypto = data.get("加密永续合约") or {}

    m_amp = []
    for x in (metal.get("外盘连续") or []) + (metal.get("国内主连") or []):
        if x.get("振幅%") is not None:
            m_amp.append("%s %s%%" % (x.get("名称"), x["振幅%"]))

    c_amp, c_rate = [], []
    for x in crypto.get("合约") or []:
        if x.get("24h振幅%") is not None:
            c_amp.append("%s %s%%" % (x.get("名称"), x["24h振幅%"]))
        if x.get("最新资金费率") is not None:
            c_rate.append("%s %s" % (x.get("名称"), x["最新资金费率"]))

    if not (m_amp or c_amp or c_rate):
        return None

    parts = []
    if m_amp:
        parts.append("贵金属期货当日振幅：" + "、".join(m_amp)
                     + "（新浪财经，%s 抓取；振幅为计算值，公式见原始数据）。"
                     % data.get("抓取时间_北京", ""))
    if c_amp:
        parts.append("加密永续合约 24h 振幅：" + "、".join(c_amp)
                     + "（Binance fapi，各合约行情截止时点见原始数据）。")
    if c_rate:
        parts.append("当期资金费率（小数、非年化）：" + "、".join(c_rate)
                     + "；费率由交易所按周期结算，与涨跌方向无关。")
    parts.append("口径提示：收盘价 / 实时快照 / 24小时滚动三者不同，不做跨市场收益率比较。"
                 "以上仅为带杠杆品种的波动与持仓成本记录，不构成任何参与指引。")
    return "".join(parts)


def section_specs(data):
    """返回 (栏目列表, 标题市场范围, 补充约束)。第 6 栏按当日数据动态决定。"""
    metal = data.get("贵金属期货") or {}
    has_metal = bool(metal.get("外盘连续") or metal.get("国内主连"))
    has_crypto = bool((data.get("加密永续合约") or {}).get("合约"))

    scope = "A股"
    if has_metal:
        scope += "·贵金属期货"
    if has_crypto:
        scope += "·加密永续"

    specs = list(BASE_SECTIONS)
    extra = "本期数据以 A 股为主，不涉及衍生品操作性描述。"
    if has_metal or has_crypto:
        specs.append(LEVERAGE_SECTION)
        extra = EXTRA_RULES
    return specs, scope, extra


def build_section_prompt(data, name, spec, extra, slim_prefixes=None):
    """单栏目提示词：数据输入 + 只写一个栏目的短输出要求。"""
    data_text = slim_data(data, slim_prefixes) if slim_prefixes else format_data(data)
    return (
        "以下是当天多市场真实数据输入。请只写「" + name + "」这一个栏目。\n\n"
        "【数据输入】\n" + data_text + "\n\n"
        "【本栏目要求】\n" + spec + "\n\n"
        "【补充约束】\n" + extra + "\n\n"
        "【输出要求】\n"
        "60-90 字，直接给正文：不要标题、不要前言、不要总结、不要分点编号、不要写免责声明。\n"
        "个别字段缺失就跳过该字段，用已有数据写满 60-90 字；"
        "不要因为缺少某个数字就整体放弃本栏目。\n"
    )


def read_key():
    key_path = os.path.join(BASE_DIR, "api_key.txt")
    if not os.path.exists(key_path):
        return None
    with open(key_path, "r", encoding="utf-8", errors="ignore") as f:
        # 只取第一行非空、非注释内容；不打印明文
        for line in f:
            line = line.strip()
            if line and not line.startswith("#"):
                return line
    return None


def _call_llm_stream(user_prompt, key):
    """流式调用桥接代理，拼接 delta.content 得到正文。

    上游 /v1/responses 非流式会断连，必须走流式；
    桥接代理把 Responses SSE 翻译成标准 chat.completion.chunk。
    """
    payload = {
        "model": MODEL,
        "stream": True,
        "messages": [
            {"role": "system", "content": SYSTEM_PROMPT},
            {"role": "user", "content": user_prompt},
        ],
    }
    body = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(
        API_BASE + "/chat/completions",
        data=body,
        headers={
            "Content-Type": "application/json",
            "Authorization": "Bearer " + key,
            "User-Agent": "Cline/3.0",
        },
        method="POST",
    )
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    parts = []
    with opener.open(req, timeout=SOCKET_TIMEOUT) as resp:
        for raw in resp:
            line = raw.decode("utf-8", "replace").strip()
            if not line.startswith("data:"):
                continue
            data = line[5:].strip()
            if data == "[DONE]":
                break
            try:
                ev = json.loads(data)
            except ValueError:
                continue
            if isinstance(ev, dict) and ev.get("error"):
                raise RuntimeError("上游返回错误: " + str(ev["error"])[:300])
            for ch in ev.get("choices") or []:
                delta = ch.get("delta") or {}
                if delta.get("content"):
                    parts.append(delta["content"])
    text = "".join(parts).strip()
    if not text:
        raise RuntimeError("流式响应为空（未收到任何 delta.content）")
    return text


def call_llm(user_prompt, key, retries=2):
    """可恢复错误重试；鉴权/额度类 HTTP 错误立即抛出，不浪费调用次数。"""
    last = None
    for attempt in range(1, retries + 1):
        try:
            return _call_llm_stream(user_prompt, key)
        except urllib.error.HTTPError as e:
            detail = e.read().decode("utf-8", "replace")[:400]
            if e.code == 502 and "无法连接上游" in detail:
                last = RuntimeError("上游连接失败: " + detail[:200])
            else:
                print("模型调用失败 HTTP %s : %s" % (e.code, detail), flush=True)
                raise
        except (urllib.error.URLError, OSError, RuntimeError) as e:
            last = e
        if attempt < retries:
            wait = 2 * attempt
            print("  上游暂时不可用，%d 秒后重试..." % wait, flush=True)
            time.sleep(wait)
    raise last


def _gen_one(idx, name, spec, extra, data, key):
    """单个栏目生成，供线程池调用。返回 (顺序, 栏目名, 正文或 None)。"""
    slim = DERIV_BLOCKS if name == LEVERAGE_SECTION[0] else None
    try:
        text = call_llm(build_section_prompt(data, name, spec, extra, slim),
                        key, retries=1).strip()
    except urllib.error.HTTPError:
        print("  [%d] %s：模型返回鉴权/额度类错误（详见上方）" % (idx, name), flush=True)
        return idx, name, None
    except Exception as e:
        print("  [%d] %s：跳过（%s）" % (idx, name, repr(e)[:100]), flush=True)
        return idx, name, None
    if not text or ("数据不足" in text and len(text) < 15):
        print("  [%d] %s：跳过（无有效内容）" % (idx, name), flush=True)
        return idx, name, None
    print("  [%d] %s：完成（%d 字）" % (idx, name, len(text)), flush=True)
    return idx, name, text


def main():
    date_str = sys.argv[1] if len(sys.argv) > 1 else datetime.now(CST).strftime("%Y-%m-%d")
    data_path = os.path.join(BASE_DIR, "data", date_str + ".json")
    if not os.path.exists(data_path):
        print("错误：找不到数据文件", data_path)
        print("请先运行：python fetch_data.py data/" + date_str + ".json")
        sys.exit(1)
    with open(data_path, "r", encoding="utf-8") as f:
        data = json.load(f)

    key = read_key()
    if not key:
        print("错误：API Key 未配置。")
        print("请打开下面这个文件，把 API Key 粘贴成一行后保存：")
        print("  " + os.path.join(BASE_DIR, "api_key.txt"))
        print("key 从 AgentRouter 控制台的「API 密钥」页面获取，与 Cline 里用的是同一个。")
        sys.exit(1)

    specs, scope, extra = section_specs(data)
    print("分段并发生成：共 %d 个栏目 | 模型 %s | 3 并发" % (len(specs), MODEL), flush=True)
    # 并发让总耗时约等于最慢的一批，而不是 6 段相加
    with ThreadPoolExecutor(max_workers=3) as pool:
        futures = [
            pool.submit(_gen_one, i, name, spec, extra, data, key)
            for i, (name, spec) in enumerate(specs, 1)
        ]
        results = [f.result() for f in as_completed(futures)]

    # 并发时上游偶发排队超时；对失败栏目串行补写一轮，避免拖累整份日报
    spec_by_name = dict(specs)
    final = []
    for idx, name, text in sorted(results):
        if text:
            final.append((idx, name, text))
            continue
        print("  串行补写 [%d] %s ..." % (idx, name), flush=True)
        _, _, retried = _gen_one(idx, name, spec_by_name[name], extra, data, key)
        if retried:
            final.append((idx, name, retried))
        else:
            print("  [%d] %s：最终跳过（不影响其余栏目）" % (idx, name), flush=True)

    if not any(name == LEVERAGE_SECTION[0] for _, name, _ in final):
        fb = fallback_leverage(data)
        if fb:
            print("  杠杆的价签：AI 生成失败，改用真实数据事实段兜底", flush=True)
            final.append((len(specs), LEVERAGE_SECTION[0], fb))

    blocks = ["## " + name + "\n\n" + text for _, name, text in sorted(final)]
    if not blocks:
        print("错误：所有栏目均生成失败。请检查上方模型报错（常见：额度用尽）。", flush=True)
        sys.exit(1)

    content = ("风险观察日报 | " + date_str + " | " + scope + "\n\n"
               + "\n\n".join(blocks) + DISCLAIMER)

    out_path = os.path.join(BASE_DIR, "reports", date_str + ".md")
    with open(out_path, "w", encoding="utf-8") as f:
        f.write(content + "\n")
    print("日报已生成:", out_path, flush=True)
    print("栏目数:", len(blocks), "/", len(specs), "| 免责声明: 已由脚本附加", flush=True)


if __name__ == "__main__":
    main()
