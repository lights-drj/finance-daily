@echo off
chcp 65001 >nul
cd /d "%~dp0"
set PY=C:\Users\76536\AppData\Local\Programs\Python\Python313\python.exe

echo ============================================
echo   Risk-Education Finance Daily - A-Share
echo ============================================
echo.

"%PY%" run_daily.py %1

echo.
pause
