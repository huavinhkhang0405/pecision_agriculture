@echo off
title Mekong Precision Agriculture - Master Launcher
echo ======================================================================
echo    KHOI DONG TOAN BO HE THONG MEKONG PRECISION AGRICULTURE (WSL)
echo ======================================================================
echo [*] Dang khoi dong toan bo he thong tren moi truong WSL Ubuntu...
echo [*] Bao gom: Web Decision Platform, Mo phong 42 tram, ESP32 Wokwi, AI Sentinel
echo [*] Vui long doi trong giay lat...
echo.

wsl -d Ubuntu --cd /home/rockyhua/projects/pecision_agriculture ./run_all.sh %*

echo.
echo ======================================================================
echo    TIEN TRINH DA HOAN TAT.
echo ======================================================================
pause