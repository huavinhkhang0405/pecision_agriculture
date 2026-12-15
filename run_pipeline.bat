@echo off
cd /d "%~dp0"
echo ======================================================================
echo    HE THONG THU THAP DU LIEU TU DONG: ERA5-LAND (WINDOWS LAUNCHER)
echo ======================================================================
wsl -d Ubuntu --cd /home/rockyhua/projects/pecision_agriculture ./run_pipeline.sh %*
pause
