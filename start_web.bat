@echo off
title Mekong Precision Agriculture - Web Platform
echo ======================================================================
echo    KHOI DONG HE THONG WEB DECISION PLATFORM (CONG 3000)
echo ======================================================================
echo [*] Dang khoi dong Web Server tai http://localhost:3000 ...
echo [*] Luu y: Giu nguyen cua so nay trong khi su dung giao dien Web!
echo.
cd /d "%~dp0stitch_smart_irrigation_decision_platform"
start "" "http://localhost:3000"
"C:\Program Files\nodejs\node.exe" server.js
pause