#!/usr/bin/env bash
set -e

# Chuyen den thu muc goc cua du an
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

echo "======================================================================"
echo "    HE THONG THU THAP DU LIEU TU DONG: ERA5-LAND (PRECISION AGRI)"
echo "======================================================================"

# 1. Kiem tra Virtual Environment (.venv)
if [ ! -d ".venv" ]; then
    echo "[Buoc 1/3] Dang khoi tao moi truong ao (.venv)..."
    python3 -m venv .venv
else
    echo "[Buoc 1/3] Moi truong ao (.venv) da san sang."
fi

# 2. Kich hoat moi truong ao va kiem tra dependencies
source .venv/bin/activate

echo "[Buoc 2/3] Kiem tra thu vien phu thuoc (requirements.txt)..."
pip install -q -r requirements.txt

# Nap bien moi truong tu .env neu co
if [ -f ".env" ]; then
    set -a
    source .env 2>/dev/null || true
    set +a
fi

# 3. Chay crawl va tu dong validate
echo "[Buoc 3/3] Khoi dong tien trinh crawl va xac thuc du lieu..."
python crawl_era5_land.py "$@"

echo "======================================================================"
echo "    TOAN BO TIEN TRINH HOAN TAT!"
echo "======================================================================"
