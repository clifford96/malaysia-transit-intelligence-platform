import os
import zipfile
from datetime import datetime
from pathlib import Path
from urllib.parse import urlparse

import requests
from dotenv import load_dotenv


load_dotenv()

AGENCIES = ["rapid-bus-mrtfeeder", "rapid-rail-kl"]
BASE_URL = os.getenv(
    "GTFS_STATIC_BASE_URL",
    "https://api.data.gov.my/gtfs-static/prasarana?category=",
)
OUTPUT_DIR = Path("data/gtfs_static")
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
PROXY_ENV_VARS = (
    "HTTPS_PROXY",
    "https_proxy",
    "HTTP_PROXY",
    "http_proxy",
    "ALL_PROXY",
    "all_proxy",
)
BLOCKED_LOOPBACK_PROXIES = {
    ("127.0.0.1", 9),
    ("localhost", 9),
    ("::1", 9),
}


def validate_base_url(base_url: str) -> None:
    parsed_url = urlparse(base_url)

    if parsed_url.scheme not in {"http", "https"} or not parsed_url.netloc:
        raise RuntimeError(
            "GTFS static base URL is invalid. Set GTFS_STATIC_BASE_URL to a full "
            f"http(s) URL. Current value: {base_url!r}"
        )


def should_bypass_env_proxies() -> bool:
    for env_var in PROXY_ENV_VARS:
        proxy_value = os.getenv(env_var)
        if not proxy_value:
            continue

        parsed_proxy = urlparse(proxy_value)
        if (parsed_proxy.hostname, parsed_proxy.port) in BLOCKED_LOOPBACK_PROXIES:
            return True

    return False


def build_session() -> requests.Session:
    session = requests.Session()

    if should_bypass_env_proxies():
        session.trust_env = False

    return session


def download_feed(session: requests.Session, agency: str) -> None:
    url = f"{BASE_URL}{agency}"

    response = session.get(url, timeout=60)
    response.raise_for_status()

    date_str = datetime.now().strftime("%Y%m%d")

    zip_path = OUTPUT_DIR / f"{agency}_{date_str}.zip"
    extract_path = OUTPUT_DIR / f"{agency}_{date_str}"

    with open(zip_path, "wb") as file:
        file.write(response.content)

    with zipfile.ZipFile(zip_path, "r") as zip_ref:
        zip_ref.extractall(extract_path)

    print(f"Downloaded: {zip_path}")
    print(f"Extracted to: {extract_path}")


def main():
    validate_base_url(BASE_URL)
    session = build_session()

    for agency in AGENCIES:
        download_feed(session, agency)


if __name__ == "__main__":
    main()
