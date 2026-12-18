"""Collect district-month rights transfers and publish a separate Site feed."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
import gzip
from http.client import IncompleteRead
import json
import os
from pathlib import Path
import re
import subprocess
from threading import Event, Lock
from time import monotonic, sleep
import unicodedata
from urllib.error import HTTPError, URLError
from urllib.parse import unquote, urlencode
from urllib.request import urlopen
from xml.etree import ElementTree as ET

API = "https://apis.data.go.kr/1613000/RTMSDataSvcSilvTrade/getRTMSDataSvcSilvTrade"
START = "200706"
KST = timezone(timedelta(hours=9))
MAX_RAW = 8 * 1024 * 1024
MAX_FEED = 4 * 1024 * 1024
MAX_ARCHIVE = 100 * 1024 * 1024
FIELDS = frozenset("""aptNm umdNm jibun sggCd dealYear dealMonth dealDay dealAmount
excluUseAr floor cdealDay cancelDealDay cdealType dealingGbn estateAgentSggNm
buyerGbn slerGbn rightGbn rightsType dealType dealGbn transGbn reqGbn tradeType
houseType aptRightGbn saleType gubun""".split())


class QuotaReached(RuntimeError):
    pass


def name_key(value):
    text = unicodedata.normalize("NFKC", value)
    return "".join(char for char in text if char.isalnum()).casefold()


def months(as_of):
    return [f"{year}{month:02d}" for year in range(2007, as_of.year + 1)
            for month in range(1, 13) if START <= f"{year}{month:02d}" <= as_of.strftime("%Y%m")]


def plan(regions, covered, as_of, limit):
    calendar = months(as_of)
    jobs = [(region, month) for month in reversed(calendar) for region in sorted(regions)]
    recent = set(calendar[-4:])
    return [job for job in jobs if job[1] in recent or job not in covered][:limit]


def parse_page(root):
    result = (root.findtext("./header/resultCode") or root.findtext(".//returnReasonCode") or "").strip()
    if result.isdecimal() and int(result) == 22:
        raise QuotaReached("API daily quota reached")
    if result.isdecimal() and int(result) == 3:
        message = " ".join(root.itertext()).upper().replace("_", " ")
        if "NO DATA" in message or "NODATA" in message or "데이터 없음" in message:
            return 0, []
    if not result.isdecimal() or int(result) != 0:
        raise RuntimeError(f"API result {result if result.isdecimal() else 'unrecognized'}")
    total = root.findtext("./body/totalCount")
    if not total or not total.strip().isdecimal():
        raise RuntimeError("API response lacks a valid totalCount")
    rows = [{field.tag: (field.text or "").strip() for field in item} for item in root.findall("./body/items/item")]
    return int(total), rows


def trade(row, region, month):
    day = date(int(row["dealYear"]), int(row["dealMonth"]), int(row["dealDay"]))
    area = float(row["excluUseAr"])
    price = int(row["dealAmount"].replace(",", ""))
    if not row.get("aptNm") or day.strftime("%Y%m") != month or row.get("sggCd") not in (None, "", region):
        raise ValueError("wrong apartment, region or month")
    if not 0 < area < 1000 or price <= 0:
        raise ValueError("invalid area or price")
    tags = {value.replace(" ", "") for key, value in row.items()
            if key not in {"aptNm", "umdNm", "jibun"} and isinstance(value, str)}
    kinds = tags & {"입주권", "조합원입주권", "분양권"}
    kind = "분양권" if kinds == {"분양권"} else "입주권" if kinds and "분양권" not in kinds else "분양·입주권"
    cancel_day = row.get("cdealDay") or row.get("cancelDealDay") or ""
    return {"date": day.isoformat(), "area": area, "price": price,
            "floor": int(row["floor"]) if row.get("floor") else None,
            "kind": kind, "cancelled": bool(cancel_day) or row.get("cdealType") in {"O", "Y", "1"},
            "cancelDate": cancel_day or None}


class TransientFailure(RuntimeError):
    pass


def batches(jobs, retry):
    for start in range(0, len(jobs), 96):
        yield jobs[start:start + 96], False
    if retry:
        sleep(15)
        for start in range(0, len(retry), 96):
            yield retry[start:start + 96], True


class Collector:
    def __init__(self, key):
        self.key = key
        self.lock = Lock()
        self.quota = Event()
        self.last = 0
        self.calls = 0

    def page(self, region, month, page_number, final=False):
        query = urlencode({"serviceKey": self.key, "LAWD_CD": region, "DEAL_YMD": month,
                           "pageNo": page_number, "numOfRows": 1000})
        delays = () if final else (2, 5, 12, 30, 60)
        for attempt in range(len(delays) + 1):
            with self.lock:
                if self.quota.is_set():
                    raise QuotaReached("API quota reached")
                sleep(max(0, self.last + .25 - monotonic()))
                self.last = monotonic()
                self.calls += 1
            try:
                with urlopen(f"{API}?{query}", timeout=25) as response:
                    payload = response.read(MAX_RAW + 1)
                if len(payload) > MAX_RAW:
                    raise RuntimeError("API page size limit exceeded")
                return parse_page(ET.fromstring(payload))
            except QuotaReached:
                self.quota.set()
                raise
            except HTTPError as error:
                error.close()
                if error.code == 429:
                    self.quota.set()
                    raise QuotaReached("API returned HTTP 429") from None
                if error.code < 500 and error.code != 408:
                    raise RuntimeError(f"HTTP {error.code}") from None
                reason = f"HTTP {error.code}"
            except (OSError, IncompleteRead, ET.ParseError) as error:
                reason = type(error.reason).__name__ if isinstance(error, URLError) else type(error).__name__
            if attempt == len(delays):
                raise TransientFailure(reason)
            print(f"{region}/{month} page {page_number}: {reason}, retry in {delays[attempt]}s", flush=True)
            sleep(delays[attempt])

    def fetch(self, job, final=False):
        region, month = job
        rows = []
        total = None
        for number in range(1, 101):
            page_total, page_rows = self.page(region, month, number, final)
            total = page_total if total is None else total
            if page_total != total or len(rows) + len(page_rows) > total or (not page_rows and len(rows) < total):
                raise RuntimeError("page count mismatch")
            rows.extend(page_rows)
            if len(rows) == total:
                for row in rows:
                    trade(row, region, month)
                public_fields = sorted(set().union(*(row.keys() for row in rows))) if rows else []
                # Keep known public fields and preserve any explicit rights-type field.
                return [{field: row[field] for field in public_fields if field in row and (
                    field in FIELDS or (row[field].replace(" ", "") in {"입주권", "조합원입주권", "분양권"}))}
                    for row in rows]
        raise RuntimeError("API page limit exceeded")


def encode(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), sort_keys=True).encode()


def write(path, payload):
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_bytes(payload)
    tmp.replace(path)


def read_archive(folder):
    rows, checked = {}, {}
    if sum(item.stat().st_size for item in folder.glob("*/*.json.gz")) > MAX_ARCHIVE:
        raise RuntimeError("archive size limit exceeded")
    for item in folder.glob("*/*.json.gz"):
        job = (item.parent.name, item.name.removesuffix(".json.gz"))
        with gzip.open(item, "rb") as stream:
            contents = stream.read(MAX_RAW + 1)
        if len(contents) > MAX_RAW:
            raise RuntimeError("archive partition size limit exceeded")
        part = json.loads(contents)
        if (part["region"], part["month"]) != job or part["total"] != len(part["rows"]):
            raise RuntimeError(f"archive partition mismatch: {job}")
        rows[job], checked[job] = part["rows"], part["checkedAt"]
    return rows, checked


def build_feed(targets, parts, as_of):
    indexed = {}
    results = {}
    coverage = {}
    calendar = set(months(as_of))
    for candidate in targets:
        region, identifier = candidate["code"], candidate["id"]
        for name in {candidate["n"], *candidate.get("rightsAliases", [])}:
            indexed.setdefault((region, name_key(name)), set()).add(identifier)
        results[identifier] = []
        coverage.setdefault(region, {"completed": 0, "expected": len(calendar), "from": None, "through": None})
    for (region, month), rows in sorted(parts.items()):
        if region not in coverage or month not in calendar:
            continue
        state = coverage[region]
        state["completed"] += 1
        state["from"] = state["from"] or month
        state["through"] = month
        for raw in rows:
            identifiers = indexed.get((region, name_key(raw.get("aptNm", ""))), ())
            if identifiers:
                item = trade(raw, region, month)
                if item["date"] <= as_of.isoformat():
                    for identifier in identifiers:
                        results[identifier].append(item)
    for records in results.values():
        records.sort(key=lambda row: (row["date"], row["price"], row["area"]), reverse=True)
    return {"schemaVersion": 1, "asOf": as_of.isoformat(), "startMonth": START,
            "coverage": coverage, "targets": results}


def load_targets(catalog, extras):
    candidates = json.loads(catalog.read_text(encoding="utf-8"))["candidates"]
    extension = json.loads(extras.read_text(encoding="utf-8"))
    unique = {}
    for candidate in [*candidates, *extension]:
        if not candidate.get("n") or candidate.get("retired") or candidate.get("status") == "archived":
            continue
        if re.fullmatch(r"\d{5}", str(candidate.get("code"))):
            unique[candidate["id"]] = candidate
    return list(unique.values())


def publish(destination):
    def git(*args):
        result = subprocess.run(["git", "-C", str(destination), *args], check=False)
        if result.returncode:
            raise RuntimeError(f"git {args[0]} failed ({result.returncode})")
    git("add", "--", "rights")
    status = subprocess.check_output(["git", "-C", str(destination), "status", "--porcelain", "--", "rights"])
    if status:
        git("-c", "user.name=github-actions[bot]", "-c",
            "user.email=41898282+github-actions[bot]@users.noreply.github.com",
            "commit", "-m", "Publish validated MOLIT apartment rights checkpoint")
        git("push", "origin", "HEAD:refs/heads/rights-archive")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--archive-worktree", type=Path, required=True)
    parser.add_argument("--catalog", type=Path, default=Path("site-data/candidate-catalog.json"))
    parser.add_argument("--supplements", type=Path, default=Path("site-data/rights-supplements.json"))
    parser.add_argument("--mode", choices=("daily", "backfill"), default="daily")
    parser.add_argument("--publish", action="store_true")
    options = parser.parse_args()
    key = unquote(os.environ.get("MOLIT_SERVICE_KEY", "").strip())
    if not key:
        parser.exit(1, "MOLIT_SERVICE_KEY is not configured\n")
    today = datetime.now(KST).date()
    targets = load_targets(options.catalog, options.supplements)
    regions = {target["code"] for target in targets}
    if not regions:
        raise RuntimeError("no candidate regions")
    root = options.archive_worktree / "rights"
    raw_dir = root / "raw"
    rows, checked = read_archive(raw_dir)
    jobs = plan(regions, rows, today, 3200 if options.mode == "backfill" else 360)
    if options.mode == "daily":
        calendar = set(months(today))
        planned = set(jobs)
        audit = sorted((job for job in rows if job[0] in regions and job[1] in calendar and job not in planned),
                       key=lambda job: (checked[job], job))
        jobs.extend(audit[:48])
    collector = Collector(key)
    stop = False
    failures = 0
    retry = []
    with ThreadPoolExecutor(max_workers=5) as pool:
        for batch, final in batches(jobs, retry):
            pending = {job: pool.submit(collector.fetch, job, final) for job in batch}
            succeeded = 0
            for (region, month), task in pending.items():
                try:
                    records = task.result()
                except QuotaReached:
                    stop = True
                    continue
                except TransientFailure as error:
                    if final:
                        print(f"::warning::{region}/{month}: {error}; refresh incomplete, prior data retained")
                        failures += 1
                    else:
                        retry.append((region, month))
                        print(f"{region}/{month}: {error}; queued for final pass")
                    continue
                except (RuntimeError, ValueError, KeyError) as error:
                    print(f"{region}/{month}: {error}", flush=True)
                    failures += 1
                    continue
                job = (region, month)
                if rows.get(job) and not records:
                    print(f"{region}/{month}: prior nonempty partition became empty; kept previous data", flush=True)
                    failures += 1
                    continue
                data = encode({"region": region, "month": month, "checkedAt": today.isoformat(),
                               "total": len(records), "rows": records})
                if len(data) > MAX_RAW:
                    raise RuntimeError("archive partition size limit exceeded")
                write(raw_dir / region / f"{month}.json.gz", gzip.compress(data, mtime=0))
                rows[job] = records
                succeeded += 1
            if succeeded:
                if sum(item.stat().st_size for item in raw_dir.glob("*/*.json.gz")) > MAX_ARCHIVE:
                    raise RuntimeError("archive size limit exceeded")
                feed = build_feed(targets, rows, today)
                data = encode(feed)
                if len(data) > MAX_FEED:
                    raise RuntimeError("Site feed size limit exceeded")
                write(root / "latest.json", data)
                if options.publish:
                    publish(options.archive_worktree)
                states = feed["coverage"].values()
                print(f"Checkpoint: {sum(state['completed'] for state in states)}/"
                      f"{sum(state['expected'] for state in states)} district-months; "
                      f"{sum(map(len, feed['targets'].values()))} candidate rights records; {collector.calls} calls",
                      flush=True)
            if stop:
                print("API quota reached; the next run resumes the unfinished months.", flush=True)
                break
    if retry and not stop:
        print(f"Final pass: {len(retry)} district-months attempted")
    if failures:
        parser.exit(1, f"{failures} month(s) need retry; successful checkpoints were retained.\n")
    if stop:
        parser.exit(1, "Collection paused at the API quota.\n")


if __name__ == "__main__":
    main()
