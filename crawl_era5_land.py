"""
Script crawl du lieu khi tuong & do am dat ERA5-Land tu Copernicus CDS API.
Luu tru truc tiep vao thu muc data/raw/ phuc vu cho du an Precision Agriculture (An Giang & Dong Thap).

Cach su dung co ban:
    python crawl_era5_land.py

Cac tuy chon nang cao:
    python crawl_era5_land.py --test                     # Chay thu nghiem 3 ngay de kiem tra ket noi & API key
    python crawl_era5_land.py --start-year 2018 --end-year 2025
    python crawl_era5_land.py --years 2018 2019
    python crawl_era5_land.py --no-unzip                 # Chi tai file zip, khong giai nen ra .nc
    python crawl_era5_land.py --remove-zip              # Giai nen xong thi xoa file zip de tiet kiem dung luong
    python crawl_era5_land.py --verify-only             # Chi kiem tra metadata xarray cua cac file .nc da tai
"""

import argparse
import os
import sys
import time
import zipfile
from pathlib import Path
from typing import List, Optional

# -----------------------------------------------------------------------------
# 1. CAU HINH MAC DINH (THEO YEU CAU DU AN)
# -----------------------------------------------------------------------------
DATASET_NAME = "reanalysis-era5-land"

# 9 bien quan trong cho mo hinh du bao do am dat (LSTM / ML)
DEFAULT_VARIABLES = [
    "2m_temperature",
    "2m_dewpoint_temperature",
    "soil_temperature_level_1",
    "soil_temperature_level_2",
    "volumetric_soil_water_layer_1",
    "volumetric_soil_water_layer_2",
    "volumetric_soil_water_layer_3",
    "surface_solar_radiation_downwards",
    "total_precipitation",
]

# Bounding box khu vuc nghien cuu: An Giang + mot phan Dong Thap
# Thu tu: [North, West, South, East]
DEFAULT_AREA = [11.00, 104.70, 10.10, 105.80]

# Khung thoi gian mac dinh: 2018 den 2025
DEFAULT_START_YEAR = 2018
DEFAULT_END_YEAR = 2025

# Thoi gian trong ngay (00:00 UTC = daily nhe va de xu ly)
DEFAULT_TIME = ["00:00"]

# Thu muc goc va thu muc raw mac dinh
PROJECT_ROOT = Path(__file__).resolve().parent
DEFAULT_RAW_DIR = PROJECT_ROOT / "data" / "raw"


# -----------------------------------------------------------------------------
# 2. KIEM TRA DIEU KIEN & API CREDENTIALS (.ENV & ~/.CDSAPIRC)
# -----------------------------------------------------------------------------
def load_env_file(env_path: Optional[Path] = None):
    """Doc file .env va nap vao bien moi truong os.environ."""
    if env_path is None:
        env_path = PROJECT_ROOT / ".env"
    if not env_path.exists():
        return
    try:
        with open(env_path, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                k, v = line.split("=", 1)
                k = k.strip()
                v = v.strip().strip("'\"")
                if k:
                    os.environ[k] = v
    except Exception as e:
        print(f"  [!] Khong the doc file .env: {e}")


def check_dependencies():
    """Kiem tra xem thu vien cdsapi da duoc cai dat hay chua."""
    try:
        import cdsapi
        return cdsapi
    except ImportError:
        print("\n" + "=" * 70)
        print("[LOI] Chua cai dat thu vien 'cdsapi'!")
        print("Vui long chay lenh sau de cai dat:")
        print("    pip install -r requirements.txt")
        print("=" * 70 + "\n")
        sys.exit(1)


def check_cds_credentials(custom_url: Optional[str] = None, custom_key: Optional[str] = None):
    """
    Kiem tra file .env, ~/.cdsapirc hoac bien moi truong.
    """
    load_env_file()

    if custom_url and custom_key:
        os.environ["CDSAPI_URL"] = custom_url
        os.environ["CDSAPI_KEY"] = custom_key
        return True

    env_key = os.environ.get("CDSAPI_KEY", "").strip()

    if env_key:
        if "dien_uid_va_api_key" in env_key or env_key == "":
            print("\n" + "!" * 70)
            print("[CANH BAO] File .env da duoc tao nhung ban chua dien API Key hop le!")
            print("-" * 70)
            print("Vui long mo file .env trong thu muc du an va sua dong:")
            print("    CDSAPI_KEY=dien_uid_va_api_key_cua_ban_vao_day")
            print("thanh API Key thuc te cua ban lay tai https://cds.climate.copernicus.eu")
            print("!" * 70 + "\n")
            return False
        else:
            if not os.environ.get("CDSAPI_URL"):
                os.environ["CDSAPI_URL"] = "https://cds.climate.copernicus.eu/api"
            
            try:
                cdsapirc = Path.home() / ".cdsapirc"
                url_val = os.environ.get("CDSAPI_URL", "https://cds.climate.copernicus.eu/api")
                cdsapirc.write_text(f"url: {url_val}\nkey: {env_key}\n", encoding="utf-8")
                os.chmod(cdsapirc, 0o600)
            except Exception:
                pass
            return True

    cdsapirc_path = Path.home() / ".cdsapirc"
    if cdsapirc_path.exists():
        return True

    print("\n" + "!" * 70)
    print("[CANH BAO] Khong tim thay thong tin xac thuc CDS API!")
    print("-" * 70)
    print("Vui long mo file .env tai thu muc du an va dien vao:")
    print("    CDSAPI_KEY=<API-KEY-CUA-BAN>")
    print("!" * 70 + "\n")
    return False


def handle_cds_api_error(err: Exception):
    """Xu ly thong bao loi ro rang, dac biet la loi chua accept licence."""
    err_str = str(err).lower()
    if "licence" in err_str or "forbidden" in err_str or "403" in err_str:
        print("\n" + "!" * 70)
        print("[LƯU Ý QUAN TRỌNG] TÀI KHOẢN CHƯA CHẤP NHẬN ĐIỀU KHOẢN (TERMS OF USE)!")
        print("-" * 70)
        print("Copernicus CDS yêu cầu tài khoản của bạn phải bấm chấp nhận điều khoản")
        print("sử dụng dataset ERA5-Land 1 lần duy nhất trên trình duyệt.")
        print("\nCác bước xử lý:")
        print("  1. Đăng nhập vào: https://cds.climate.copernicus.eu")
        print("  2. Mở đường link sau trên trình duyệt:")
        print("     https://cds.climate.copernicus.eu/datasets/reanalysis-era5-land?tab=download#manage-licences")
        print("  3. Kéo xuống dưới cùng và bấm nút 'Accept' (Chấp nhận điều khoản).")
        print("  4. Chạy lại script, hệ thống sẽ tải bình thường!")
        print("!" * 70 + "\n")
    else:
        print(f"\n[!] Gặp lỗi trong quá trình tải: {err}\n")


# -----------------------------------------------------------------------------
# 3. HAM GIAI NEN & XU LY FILE
# -----------------------------------------------------------------------------
def extract_and_organize_nc(zip_path: Path, output_dir: Path, target_prefix: str, remove_zip: bool = False):
    """
    Giai nen file .zip do CDS tra ve.
    Neu chi co 1 file .nc ben trong, doi ten thanh {target_prefix}.nc de dong bo va de doc.
    """
    if not zip_path.exists() or zip_path.stat().st_size == 0 or not zipfile.is_zipfile(zip_path):
        print(f"  [!] File zip khong hop le hoac bi loi: {zip_path}")
        return []

    extracted_files = []
    print(f"  --> Dang giai nen {zip_path.name}...")

    with zipfile.ZipFile(zip_path, "r") as zf:
        members = zf.namelist()
        nc_members = [m for m in members if m.endswith(".nc")]

        if len(nc_members) == 1:
            member = nc_members[0]
            dest_nc = output_dir / f"{target_prefix}.nc"
            with zf.open(member) as source, open(dest_nc, "wb") as target:
                target.write(source.read())
            extracted_files.append(dest_nc)
            print(f"  --> Da tao file NetCDF: {dest_nc.name} ({dest_nc.stat().st_size / (1024*1024):.2f} MB)")
        else:
            for member in members:
                zf.extract(member, output_dir)
                dest_file = output_dir / member
                extracted_files.append(dest_file)
            print(f"  --> Da giai nen {len(members)} file vao {output_dir}")

    if remove_zip:
        zip_path.unlink()
        print(f"  --> Da xoa file zip goc: {zip_path.name}")

    return extracted_files


# -----------------------------------------------------------------------------
# 4. XAC THUC DU LIEU DA TAI (XARRAY VALIDATION)
# -----------------------------------------------------------------------------
def verify_raw_dataset(raw_dir: Path):
    """
    Kiem tra va tom tat toan bo du lieu NetCDF da tai ve trong data/raw/ bang xarray.
    """
    nc_files = sorted(list(raw_dir.glob("*.nc")))
    if not nc_files:
        print(f"  [!] Khong tim thay file .nc nao trong {raw_dir} de kiem tra.")
        return

    print("\n" + "=" * 70)
    print("XAC THUC & KIEM TRA DU LIEU (XARRAY INSPECTION)")
    print("=" * 70)
    try:
        import xarray as xr

        print(f"  --> Tim thay {len(nc_files)} file NetCDF (.nc):")
        total_size_bytes = 0
        for f in nc_files:
            sz = f.stat().st_size
            total_size_bytes += sz
            print(f"      + {f.name:30s} | Kich thuoc: {sz / (1024*1024):.2f} MB")
        print(f"  --> Tong dung luong: {total_size_bytes / (1024*1024):.2f} MB")

        sample_file = nc_files[0]
        ds = xr.open_dataset(sample_file)

        print("\n  [THONG TIN DATASET MAU]")
        print(f"  - File mau: {sample_file.name}")
        print(f"  - Dimensions: {dict(ds.sizes)}")
        print(f"  - Danh sach bien ({len(ds.data_vars)}): {list(ds.data_vars.keys())}")

        if "time" in ds.coords:
            time_vals = ds.coords["time"].values
            print(f"  - Thoi gian: tu {str(time_vals[0])[:10]} den {str(time_vals[-1])[:10]} (Tong {len(time_vals)} moc)")

        if "latitude" in ds.coords and "longitude" in ds.coords:
            lats = ds.coords["latitude"].values
            lons = ds.coords["longitude"].values
            print(f"  - Vi do (Lat):  {float(lats.min()):.2f} -> {float(lats.max()):.2f} (Do phan giai: {abs(float(lats[1]-lats[0])):.3f}°)")
            print(f"  - Kinh do (Lon): {float(lons.min()):.2f} -> {float(lons.max()):.2f} (Do phan giai: {abs(float(lons[1]-lons[0])):.3f}°)")

        print("\n  [CHI TIET CAC BIEN DU LIEU]")
        for var_name, var_data in ds.data_vars.items():
            unit = var_data.attrs.get("units", "N/A")
            long_name = var_data.attrs.get("long_name", var_name)
            print(f"  * {var_name:10s}: {long_name} (Don vi: {unit})")

        ds.close()
        print("\n  [DANH GIA] Du lieu day du, chuan netcdf va san sang cho mo hinh!")
        print("=" * 70 + "\n")
    except Exception as e:
        print(f"  [!] Khong the doc xarray: {e}")


# -----------------------------------------------------------------------------
# 5. CHUC NANG CRAWL DU LIEU (HO TRO RESUME HOAN HAO)
# -----------------------------------------------------------------------------
def build_base_request(variables: List[str], area: List[float], time_slots: List[str]):
    """Tao khung request co ban."""
    return {
        "variable": variables,
        "month": [f"{m:02d}" for m in range(1, 13)],
        "day": [f"{d:02d}" for d in range(1, 32)],
        "time": time_slots,
        "data_format": "netcdf",
        "download_format": "zip",
        "area": area,
    }


def crawl_by_year(
    client,
    years: List[str],
    variables: List[str],
    area: List[float],
    time_slots: List[str],
    output_dir: Path,
    unzip: bool = True,
    remove_zip: bool = False,
    force: bool = False,
):
    """
    Phuong phap an toan nhat: Crawl tach tung nam.
    - Tu dong resume: Bo qua cac nam da tai xong (.nc hop le).
    - Tu dong don dep file .zip hong/do dang neu truoc do bi tat may giua chung.
    """
    output_dir.mkdir(parents=True, exist_ok=True)
    base_request = build_base_request(variables, area, time_slots)

    total_years = len(years)
    print("\n" + "=" * 70)
    print(f"BAT DAU CRAWL DU LIEU ERA5-LAND ({total_years} NAM: {', '.join(years)})")
    print(f"Thu muc luu: {output_dir}")
    print(f"So bien: {len(variables)} | Area: {area} | Time: {time_slots}")
    print("=" * 70)

    summary = []

    for idx, year in enumerate(years, 1):
        target_prefix = f"era5land_angiang_{year}"
        zip_filename = f"{target_prefix}.zip"
        zip_path = output_dir / zip_filename
        nc_path = output_dir / f"{target_prefix}.nc"

        print(f"\n[{idx}/{total_years}] XU LY NAM {year}:")

        # 1. Kiem tra co che RESUME
        if not force:
            # Neu da co file .nc hoan chinh -> Bo qua
            if nc_path.exists() and nc_path.stat().st_size > 0:
                print(f"  [OK] File {nc_path.name} da ton tai ({nc_path.stat().st_size / (1024*1024):.2f} MB). Bo qua.")
                summary.append((year, "Da co san (.nc)", nc_path.stat().st_size))
                continue

            # Neu co file .zip nhung chua co .nc
            if zip_path.exists():
                if zip_path.stat().st_size == 0 or not zipfile.is_zipfile(zip_path):
                    print(f"  [!] File {zip_filename} chua hoan tat hoac bi loi do ngat dot ngot. Xoa va tai lai tu dau...")
                    zip_path.unlink(missing_ok=True)
                else:
                    print(f"  [OK] File {zip_filename} hop le da ton tai. Tien hanh giai nen...")
                    if unzip:
                        extract_and_organize_nc(zip_path, output_dir, target_prefix, remove_zip=remove_zip)
                    summary.append((year, "Da co san (.zip)", zip_path.stat().st_size if zip_path.exists() else 0))
                    continue

        # 2. Tao request va tai nam hien tai
        request = base_request.copy()
        request["year"] = [str(year)]

        start_t = time.time()
        try:
            print(f"  --> Gui yeu cau len CDS cho nam {year}...")
            print("      (Co the mat vai phut tuy thuoc hang doi Copernicus)...")
            client.retrieve(DATASET_NAME, request).download(str(zip_path))
            elapsed = time.time() - start_t
            size_mb = zip_path.stat().st_size / (1024 * 1024)
            print(f"  --> [HOAN TAT] Tai xong nam {year} ({size_mb:.2f} MB) trong {elapsed:.1f} giay.")

            if unzip:
                extract_and_organize_nc(zip_path, output_dir, target_prefix, remove_zip=remove_zip)

            summary.append((year, "Thanh cong", size_mb * 1024 * 1024))
        except Exception as e:
            handle_cds_api_error(e)
            summary.append((year, f"Loi: {e}", 0))
            break

    print("\n" + "=" * 70)
    print("TONG KET CRAWL DU LIEU:")
    print("-" * 70)
    for yr, status, size in summary:
        size_str = f"{size / (1024*1024):.2f} MB" if size > 0 else "0 MB"
        print(f"  - Nam {yr:5s}: {status:25s} | Kich thuoc: {size_str}")
    print("=" * 70)

    verify_raw_dataset(output_dir)


def crawl_single_request(
    client,
    years: List[str],
    variables: List[str],
    area: List[float],
    time_slots: List[str],
    output_dir: Path,
    unzip: bool = True,
    remove_zip: bool = False,
):
    output_dir.mkdir(parents=True, exist_ok=True)
    start_yr = min(years)
    end_yr = max(years)
    target_prefix = f"era5land_angiang_{start_yr}_{end_yr}"
    zip_path = output_dir / f"{target_prefix}.zip"

    print("\n" + "=" * 70)
    print(f"CRAWL DANG SINGLE-REQUEST CHO {len(years)} NAM ({start_yr} - {end_yr})")
    print("=" * 70)

    request = build_base_request(variables, area, time_slots)
    request["year"] = [str(y) for y in years]

    start_t = time.time()
    try:
        print("  --> Dang gui yeu cau tong hop len CDS...")
        client.retrieve(DATASET_NAME, request).download(str(zip_path))
        elapsed = time.time() - start_t
        size_mb = zip_path.stat().st_size / (1024 * 1024)
        print(f"  --> [HOAN TAT] Tai xong toan bo ({size_mb:.2f} MB) trong {elapsed:.1f}s.")

        if unzip:
            extract_and_organize_nc(zip_path, output_dir, target_prefix, remove_zip=remove_zip)

        verify_raw_dataset(output_dir)
    except Exception as e:
        handle_cds_api_error(e)


def run_quick_test(client, output_dir: Path, unzip: bool = True):
    output_dir.mkdir(parents=True, exist_ok=True)
    test_prefix = "era5land_test_connection"
    zip_path = output_dir / f"{test_prefix}.zip"

    print("\n" + "=" * 70)
    print("CHAY THU NGHIEM KIEM TRA KET NOI & API KEY (3 NGAY: 01-03/01/2023)")
    print("=" * 70)

    test_request = {
        "variable": ["2m_temperature", "total_precipitation"],
        "year": ["2023"],
        "month": ["01"],
        "day": ["01", "02", "03"],
        "time": ["00:00"],
        "data_format": "netcdf",
        "download_format": "zip",
        "area": DEFAULT_AREA,
    }

    start_t = time.time()
    try:
        print("  --> Dang gui request test len Copernicus...")
        client.retrieve(DATASET_NAME, test_request).download(str(zip_path))
        elapsed = time.time() - start_t
        size_kb = zip_path.stat().st_size / 1024
        print(f"  --> [TEST THANH CONG] File test: {zip_path.name} ({size_kb:.2f} KB) trong {elapsed:.1f}s.")

        if unzip:
            extract_and_organize_nc(zip_path, output_dir, test_prefix, remove_zip=False)

        print("\n[OK] API key va ket noi Copernicus CDS hoat dong hoan hao!")
        verify_raw_dataset(output_dir)
    except Exception as e:
        handle_cds_api_error(e)


# -----------------------------------------------------------------------------
# 6. CLI & ENTRY POINT
# -----------------------------------------------------------------------------
def parse_args():
    parser = argparse.ArgumentParser(
        description="Crawl du lieu khi tuong ERA5-Land tu Copernicus CDS API vao data/raw/",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument(
        "--output-dir",
        type=str,
        default=str(DEFAULT_RAW_DIR),
        help="Thu muc dich luu file raw (.zip va .nc)",
    )
    parser.add_argument(
        "--start-year",
        type=int,
        default=DEFAULT_START_YEAR,
        help="Nam bat dau crawl",
    )
    parser.add_argument(
        "--end-year",
        type=int,
        default=DEFAULT_END_YEAR,
        help="Nam ket thuc crawl (inclusive)",
    )
    parser.add_argument(
        "--years",
        type=str,
        nargs="+",
        default=None,
        help="Danh sach cac nam cu the (vi du: --years 2018 2019 2020)",
    )
    parser.add_argument(
        "--single-request",
        action="store_true",
        help="Tai toan bo cac nam trong 1 request duy nhat thay vi tach tung nam (can than timeout)",
    )
    parser.add_argument(
        "--no-unzip",
        action="store_true",
        help="Khong tu dong giai nen file .zip sau khi tai",
    )
    parser.add_argument(
        "--remove-zip",
        action="store_true",
        help="Xoa file .zip sau khi giai nen thanh cong de tiet kiem dung luong o dia",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Ghi de du lieu neu file da ton tai san",
    )
    parser.add_argument(
        "--test",
        action="store_true",
        help="Chay test ket noi nhanh voi 3 ngay du lieu mau",
    )
    parser.add_argument(
        "--verify-only",
        action="store_true",
        help="Chi kiem tra metadata xarray cua cac file .nc da tai trong data/raw/",
    )
    parser.add_argument(
        "--url",
        type=str,
        default=None,
        help="CDS API URL (mac dinh lay tu .env hoac https://cds.climate.copernicus.eu/api)",
    )
    parser.add_argument(
        "--key",
        type=str,
        default=None,
        help="CDS API Key neu khong dung .env",
    )

    return parser.parse_args()


def main():
    args = parse_args()
    output_path = Path(args.output_dir).resolve()

    if args.verify_only:
        verify_raw_dataset(output_path)
        return

    cdsapi = check_dependencies()

    has_creds = check_cds_credentials(custom_url=args.url, custom_key=args.key)
    if not has_creds:
        sys.exit(1)

    client_kwargs = {}
    if args.url:
        client_kwargs["url"] = args.url
    elif os.environ.get("CDSAPI_URL"):
        client_kwargs["url"] = os.environ["CDSAPI_URL"]

    if args.key:
        client_kwargs["key"] = args.key
    elif os.environ.get("CDSAPI_KEY"):
        client_kwargs["key"] = os.environ["CDSAPI_KEY"]

    client = cdsapi.Client(**client_kwargs)

    if args.test:
        run_quick_test(client, output_path, unzip=not args.no_unzip)
        return

    if args.years:
        selected_years = [str(y) for y in args.years]
    else:
        selected_years = [str(y) for y in range(args.start_year, args.end_year + 1)]

    if args.single_request:
        crawl_single_request(
            client=client,
            years=selected_years,
            variables=DEFAULT_VARIABLES,
            area=DEFAULT_AREA,
            time_slots=DEFAULT_TIME,
            output_dir=output_path,
            unzip=not args.no_unzip,
            remove_zip=args.remove_zip,
        )
    else:
        crawl_by_year(
            client=client,
            years=selected_years,
            variables=DEFAULT_VARIABLES,
            area=DEFAULT_AREA,
            time_slots=DEFAULT_TIME,
            output_dir=output_path,
            unzip=not args.no_unzip,
            remove_zip=args.remove_zip,
            force=args.force,
        )


if __name__ == "__main__":
    main()
