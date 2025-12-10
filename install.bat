@echo off
echo Installing CINEMATCH Dependencies...
echo =====================================

REM Install Python packages
pip install -r requirements.txt

echo.
echo =====================================
echo Installation Complete!
echo =====================================
echo.
echo To run CINEMATCH:
echo 1. python app.py
echo 2. Open browser to http://localhost:5000
echo.
echo Spark UI will be available at: http://localhost:4040
echo =====================================

pause
