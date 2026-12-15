from __future__ import annotations

import json
import logging
import random
import time
from pathlib import Path
from typing import Iterator
from urllib.error import HTTPError, URLError
from urllib.request import urlopen

logger = logging.getLogger("w4_pipeline")


def setup_logging(log_path: str | Path = "logs/pipeline.log") -> logging.Logger:
    p = Path(log_path)
    p.parent.mkdir(parents=True, exist_ok=True)
    logger.setLevel(logging.INFO)
    logger.handlers.clear()

    fmt = logging.Formatter("%(asctime)s | %(levelname)s | %(message)s")
    fh = logging.FileHandler(p, encoding="utf-8")
    fh.setFormatter(fmt)
    sh = logging.StreamHandler()
    sh.setFormatter(fmt)

    logger.addHandler(fh)
    logger.addHandler(sh)
    return logger


def fetch_page_with_retry(
    url: str,
    timeout: float = 3.0,
    max_retries: int = 6,
    base_delay: float = 0.5,
    max_delay: float = 8.0,
) -> dict:
    attempt = 0
    while True:
        try:
            with urlopen(url, timeout=timeout) as resp:
                status = getattr(resp, "status", 200)
                payload = json.loads(resp.read().decode("utf-8"))
                logger.info(f"HTTP {status} | url={url} | attempt={attempt}")
                return payload
        except HTTPError as exc:
            code = exc.code
            retry_after_hdr = exc.headers.get("Retry-After") if exc.headers else None
            if code in (429, 503) and attempt < max_retries:
                exp_wait = min(max_delay, base_delay * (2 ** attempt))
                jitter = random.uniform(0, 0.4 * exp_wait)
                ra_wait = float(retry_after_hdr) if retry_after_hdr and retry_after_hdr.isdigit() else 0.0
                wait_sec = round(max(ra_wait, exp_wait + jitter), 3)
                attempt += 1
                logger.warning(
                    f"RETRY | status={code} | retry_after={retry_after_hdr} | "
                    f"wait={wait_sec}s | attempt={attempt}/{max_retries} | url={url}"
                )
                time.sleep(wait_sec)
                continue
            logger.error(f"FAILED | status={code} | url={url}")
            raise
        except (URLError, TimeoutError) as exc:
            if attempt < max_retries:
                exp_wait = min(max_delay, base_delay * (2 ** attempt))
                wait_sec = round(exp_wait + random.uniform(0, 0.3), 3)
                attempt += 1
                logger.warning(f"NETWORK_RETRY | err={exc} | wait={wait_sec}s | attempt={attempt} | url={url}")
                time.sleep(wait_sec)
                continue
            raise


def iter_day_pages(
    day: str,
    base_url: str = "http://localhost:8000/v1/readings",
    per_page: int = 20,
    bronze_root: str | Path = "data/bronze",
) -> Iterator[dict]:
    out_dir = Path(bronze_root) / day
    out_dir.mkdir(parents=True, exist_ok=True)
    page = 1
    while True:
        url = f"{base_url}?date={day}&page={page}&per_page={per_page}"
        doc = fetch_page_with_retry(url=url)
        items = doc.get("items", [])
        out_file = out_dir / f"page_{page}.json"
        out_file.write_text(json.dumps(doc, ensure_ascii=False, indent=2), encoding="utf-8")
        logger.info(f"BRONZE_SAVED | day={day} | page={page} | items={len(items)} | file={out_file}")
        if not items:
            break
        yield doc
        if len(items) < per_page:
            break
        page += 1


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser()
    parser.add_argument("--date", required=True)
    args = parser.parse_args()
    setup_logging()
    list(iter_day_pages(args.date))
# Step 1: Paginated Bronze extraction for /v1/readings

# Step 2: Exponential backoff + jitter + Retry-After for 429/503
