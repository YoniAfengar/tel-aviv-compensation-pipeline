import json
import time
from http.client import IncompleteRead
from urllib.error import URLError
from pathlib import Path
from urllib.request import urlopen
from urllib.parse import urlencode

RAW_DIR = Path("data/raw")

CSV_URL = (
    "https://storage.googleapis.com/"
    "test_onedatai/rechov_sagur.csv"
)

API_URL = (
    "https://gisn.tel-aviv.gov.il/arcgis/rest/"
    "services/IView2/MapServer/925/query"
)

PAGE_SIZE = 1000


def query_api(**params):
    url = f"{API_URL}?{urlencode(params)}"

    for attempt in range(1, 6):
        try:
            with urlopen(url, timeout=60) as response:
                data = json.load(response)

            if "error" in data:
                raise RuntimeError(data["error"])

            return data

        except (
            IncompleteRead,
            URLError,
            OSError,
            json.JSONDecodeError,
        ) as error:
            if attempt == 5:
                raise

            delay = 2 ** attempt

            print(
                f"Request failed: {error}. "
                f"Retry {attempt}/4 in {delay}s"
            )

            time.sleep(delay)


def download_closures():
    with urlopen(CSV_URL, timeout=60) as response:
        content = response.read()

    (RAW_DIR / "rechov_sagur.csv").write_bytes(content)

    print("Street closures downloaded successfully")


def download_businesses():
    expected_count = query_api(
        where="1=1",
        returnCountOnly="true",
        f="json",
    )["count"]

    features = []
    object_ids = set()
    offset = 0

    while offset < expected_count:
        data = query_api(
            where="1=1",
            outFields="*",
            returnGeometry="true",
            orderByFields="OBJECTID ASC",
            resultOffset=offset,
            resultRecordCount=PAGE_SIZE,
            f="json",
        )

        batch = data.get("features", [])

        if not batch:
            raise RuntimeError("Unexpected empty API page")

        for feature in batch:
            object_id = feature["attributes"]["OBJECTID"]

            if object_id in object_ids:
                raise RuntimeError(
                    f"Duplicate OBJECTID: {object_id}"
                )

            object_ids.add(object_id)
            features.append(feature)

        offset += len(batch)

        print(f"Downloaded {offset}/{expected_count}")

    if len(features) != expected_count:
        raise RuntimeError("Business record count mismatch")

    output = RAW_DIR / "businesses.json"

    with output.open("w", encoding="utf-8") as f:
        json.dump(
            {"features": features},
            f,
            ensure_ascii=False,
        )

    print("Businesses downloaded successfully")


def main():
    RAW_DIR.mkdir(parents=True, exist_ok=True)

    download_closures()
    download_businesses()


if __name__ == "__main__":
    main()
