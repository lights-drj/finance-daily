@echo off
chcp 65001 >nul
cd /d "%~dp0"
set PY=C:\Users\76536\AppData\Local\Programs\Python\Python313\python.exe

REM 无人值守版本（任务计划程序专用）：
REM - 不含 pause，窗口不会挂着阻塞下次调度
REM - 全部输出追加写入 logs\yyyy-MM-dd.log，控制台关闭也有排查线索
REM 手动运行请用 run_daily.bat（带 pause，方便看结果）。

set PYTHONUTF8=1
if not exist logs mkdir logs
for /f %%i in ('powershell -NoProfile -Command "Get-Date -Format yyyy-MM-dd"') do set TODAY=%%i

echo ============================================ >> logs\%TODAY%.log
echo   Risk-Education Finance Daily - A-Share ^| %TODAY% %TIME% >> logs\%TODAY%.log
echo ============================================ >> logs\%TODAY%.log

"%PY%" run_daily.py %1 >> logs\%TODAY%.log 2>&1
