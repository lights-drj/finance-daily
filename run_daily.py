# -*- coding: utf-8 -*-
"""
一键生成日报：取数 -> 生成 Markdown。

用法：
    python run_daily.py              # 用当天日期
    python run_daily.py 2026-11-20   # 指定日期（重跑某天）

流程：
1. 调用 fetch_data.py 抓真实数据到 data/<date>.json
2. 调用 generate_report.py 生成日报到 reports/<date>.md
"""
import sys
import os
import json
import subprocess
from datetime import datetime, timezone, timedelta

CST = timezone(timedelta(hours=8))
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
PY = sys.executable


def run(script, args):
    cmd = [PY, os.path.join(BASE_DIR, script)] + args
    env = os.environ.copy()
    # AKShare 抓国内数据需直连；清掉可能干扰的代理变量
    for k in ["HTTP_PROXY", "HTTPS_PROXY", "http_proxy", "https_proxy"]:
        env.pop(k, None)
    proc = subprocess.run(cmd, cwd=BASE_DIR, env=env,
                          stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    out = proc.stdout.decode("utf-8", "replace")
    print(out)
    return proc.returncode


def main():
    date_str = sys.argv[1] if len(sys.argv) > 1 else datetime.now(CST).strftime("%Y-%m-%d")
    data_file = "data/" + date_str + ".json"
    print("=== 风险观察日报 · " + date_str + " ===")
    print("[1/2] 抓取真实数据...")
    rc = run("fetch_data.py", [data_file])
    if rc != 0:
        print("取数失败，中止。")
        sys.exit(1)
    # fetch_data.py 即使整体无数据（状态: EMPTY）也以退出码 0 结束。
    # 此时继续生成只会让 6 个栏目全部失败、白费 LLM 额度，直接中止。
    data_path = os.path.join(BASE_DIR, data_file)
    try:
        with open(data_path, encoding="utf-8") as f:
            status = json.load(f).get("状态")
    except (OSError, ValueError) as e:
        print("数据文件读取失败（" + repr(e) + "），中止。数据文件: " + data_file)
        sys.exit(1)
    if status != "OK":
        print("抓取状态为 " + str(status) + "（无任何有效数据），跳过日报生成，"
              "避免白费 LLM 调用。数据已保留在 " + data_file + " 可供排查。")
        sys.exit(1)
    print("[2/2] 生成日报...")
    rc = run("generate_report.py", [date_str])
    if rc != 0:
        print("生成失败。数据已保留在 " + data_file + " 可供排查。")
        sys.exit(1)
    print("=== 完成 ===")
    print("日报位置: reports/" + date_str + ".md")


if __name__ == "__main__":
    main()
