"""Publish complete, validated MOLIT district-month replacements; never log keys."""
import argparse
import concurrent.futures
import copy
import csv
import hashlib
import gzip
import io
import json
import os
from pathlib import Path
import re
import statistics
import time
from datetime import date, datetime, timedelta, timezone
from urllib.parse import urlencode, unquote
from urllib.request import urlopen
from urllib.error import HTTPError, URLError
from http.client import HTTPException
import xml.etree.ElementTree as ET

ROOT = Path(__file__).resolve().parents[1]
API = 'https://apis.data.go.kr/1613000/RTMSDataSvcAptTradeDev/getRTMSDataSvcAptTradeDev'
KST = timezone(timedelta(hours=9))
COLS = ['지역코드','단지명','거래일','전용면적','층','거래금액(만원)','법정동','지번','동','등기일자','거래유형','해제사유발생일','기타_cdealDay','해제여부','매수자구분','매도자구분','출처']
# Exact names verified in public regional CSVs. Extra rows are available for
# analysis/download; existing UI candidate metadata and ordering stay unchanged.
EXTRA_TARGETS = {
    ('41597', '동탄역 반도유보라 아이비파크5.0'): ((59, 60), (74, 75)),
    ('41131', '산성역자이푸르지오1단지'): ((51, 52), (59, 60)),
    ('41131', '산성역자이푸르지오2단지'): ((59, 60),),
    ('41131', '산성역자이푸르지오3단지'): ((51, 52), (59, 60)),
    ('41133', '신흥역하늘채랜더스원1단지'): ((59, 60),),
    ('41133', '신흥역하늘채랜더스원2단지'): ((59, 60),),
    ('41133', '신흥역하늘채랜더스원3단지'): ((59, 60),),
}
# Verified catalog extends collection; existing 23 UI metadata entries are retained.
CATALOG_PATH = ROOT/'site-data/candidate-catalog.json'
def catalog_candidates():
    if not CATALOG_PATH.exists():
        return []
    return json.loads(CATALOG_PATH.read_text(encoding='utf-8'))['candidates']

for candidate in catalog_candidates():
    if candidate.get('n') and candidate.get('code') and candidate.get('profiles'):
        EXTRA_TARGETS[(candidate['code'], candidate['n'])] = tuple(
            (p['lo'], p['hi']) for p in candidate['profiles'])

class CollectionError(RuntimeError):
    pass

def norm(value):
    return re.sub(r'[^0-9A-Za-z가-힣]', '', value or '').lower()

def include_aliases(targets, candidates):
    for candidate in candidates:
        for alias in candidate.get('saleAliases', []):
            key = (candidate['code'], norm(alias))
            name = candidate['n']
            if key in targets and targets[key] != name:
                raise CollectionError(f'Ambiguous sale alias: {key}')
            targets[key] = name

def source_name(row, item):
    name = item.get('aptNm', '').strip()
    if name and norm(name) != norm(row['단지명']):
        return ' · 신고 단지명 ' + name
    return ''

def clean(value):
    value = str(value or '').strip()
    return '' if value in ('-', 'nan', 'None') else value

def cancelled(row):
    return bool(clean(row.get('해제사유발생일')) or clean(row.get('기타_cdealDay')) or clean(row.get('해제여부')).upper() in ('Y','O','1'))

def months(start, cutoff):
    current = date.fromisoformat(start + '-01')
    while current <= cutoff:
        yield current.strftime('%Y%m')
        current = date(current.year + current.month // 12, current.month % 12 + 1, 1)

def sale_identity_matches(item, identity):
    if not identity:
        return True
    if norm(item.get('umdNm')) != norm(identity['dong']):
        return False
    lots = identity.get('lots', ())
    sequences = identity.get('sequences', ())
    if not lots and not sequences:
        return True
    lot = clean(item.get('jibun')).replace(' ', '')
    return lot in lots or clean(item.get('aptSeq')) in sequences

def historical_jobs(candidates, cutoff, refresh_start, verified, archived):
    result = {}
    recent_start = refresh_start.replace('-', '')
    for c in candidates:
        start = c.get('saleHistoryStart')
        if not start:
            continue
        code, name = c['code'], c['n']
        for month in months(start, cutoff):
            if month >= recent_start:
                break
            if (code, month, name) in verified or (c.get('landmark') and f'{code}/{month}' in archived):
                continue
            result.setdefault((code, month), set()).add(name)
    return result

def observed_profiles(profiles, areas):
    result = [{**profile, 'exactAreas': list(profile['exactAreas'])} for profile in profiles]
    for area in sorted(set(areas)):
        profile = next((p for p in result if p['lo'] <= area < p['hi']), None)
        if profile is None:
            band = int(area)
            profile = {'id': str(band), 'label': f'{band}㎡급', 'lo': band, 'hi': band + 1, 'exactAreas': []}
            result.append(profile)
        if area not in profile['exactAreas']:
            profile['exactAreas'].append(area)
    for profile in result:
        profile['exactAreas'].sort()
    return sorted(result, key=lambda p: p['lo'])

class TemporaryFailure(CollectionError):
    """Only transport errors eligible for retaining a prior month."""


def daily_page(deadline, delays):
    def request(*args):
        if time.monotonic() >= deadline:
            raise TemporaryFailure('Daily collection time budget exhausted')
        return fetch_page(*args, delays=delays, timeout=15)
    return request


def fetch_page(key, code, month, page, per_page=5000, *, delays=(1, 2), timeout=45):
    query = urlencode({'serviceKey': unquote(key), 'LAWD_CD': code, 'DEAL_YMD': month,
                       'pageNo': page, 'numOfRows': per_page})
    label = f"{code} {month} page {page}"
    for attempt in range(len(delays) + 1):
        wait = 0
        try:
            with urlopen(API + '?' + query, timeout=timeout) as response:
                root = ET.fromstring(response.read())
            if root.findtext('.//resultCode', '') not in ('00','000','0','200'):
                raise CollectionError(f'{code} {month} page {page}: API rejected request')
            total = root.findtext('.//totalCount')
            if total is None or not total.isdigit():
                raise CollectionError(f'{code} {month}: missing totalCount')
            items = [{node.tag: clean(node.text) for node in item} for item in root.findall('.//item')]
            return int(total), items
        except CollectionError:
            raise
        except HTTPError as exc:
            reason = f"HTTP {exc.code}"
            retry_after = (exc.headers or {}).get("Retry-After", "")
            exc.close()
            if exc.code not in (408, 500, 502, 503, 504):
                raise CollectionError(f"{label}: {reason}") from None
            if retry_after.isdigit() and len(retry_after) < 10:
                wait = int(retry_after)
                if wait > 120:
                    raise CollectionError(f"{label}: {reason}, long Retry-After") from None
        except ET.ParseError as exc:
            reason = f"XML parse error {exc.code}"
        except URLError as exc:
            reason = f"URL error ({type(exc.reason).__name__})"
        except (OSError, HTTPException) as exc:
            reason = type(exc).__name__
        except Exception as exc:
            raise CollectionError(f"{label}: unexpected {type(exc).__name__}") from None
        if attempt == len(delays):
            raise TemporaryFailure(f"{label}: {reason} after {attempt + 1} attempts")
        delay = max(wait, delays[attempt])
        print(f"{label}: {reason}, attempt {attempt + 1}, retry in {delay}s", flush=True)
        time.sleep(delay)

def site_page(*args):
    return fetch_page(*args, delays=(2, 5, 12, 30, 60))

def fetch_month(key, code, month, fetcher=site_page):
    total, rows = fetcher(key, code, month, 1)
    fingerprint = lambda chunk: hashlib.sha256(json.dumps(chunk, sort_keys=True).encode()).hexdigest()
    seen, page = {fingerprint(rows)}, 1
    while len(rows) < total:
        if not rows:
            raise CollectionError(f'{code} {month}: empty first page')
        page += 1
        if page > 100:
            raise CollectionError(f'{code} {month}: page limit exceeded')
        next_total, more = fetcher(key, code, month, page)
        if next_total != total or not more:
            raise CollectionError(f'{code} {month}: incomplete/changing result count')
        signature = fingerprint(more)
        if signature in seen:
            raise CollectionError(f'{code} {month}: repeated page')
        seen.add(signature)
        rows.extend(more)
    if len(rows) != total:
        raise CollectionError(f'{code} {month}: totalCount mismatch')
    return rows  # Separate identical-looking contracts must remain separate.

def normalize(item, code, month, targets, as_of):
    key = (code, norm(item.get('aptNm')))
    if key not in targets:
        return None
    try:
        day = date(int(item['dealYear']), int(item['dealMonth']), int(item['dealDay']))
        if day.strftime('%Y%m') != month:
            raise ValueError()
        area = float(item['excluUseAr'])
        amount = int(item['dealAmount'].replace(',', '').strip())
        floor = int(item['floor'])
        if not 0 < area < 1000 or amount <= 0:
            raise ValueError()
    except (KeyError, ValueError, TypeError):
        raise CollectionError(f'{code} {month}: invalid target record') from None
    row = dict(zip(COLS, [code, targets[key], day.isoformat(), item['excluUseAr'], str(floor), str(amount),
        item.get('umdNm',''), item.get('jibun',''), item.get('aptDong',''), item.get('rgstDate',''),
        item.get('dealingGbn') or item.get('reqGbn') or '미기재',
        item.get('cancelDealDay',''), item.get('cdealDay',''), item.get('cdealType',''),
        item.get('buyerGbn',''), item.get('slerGbn',''), f'국토부 상세 API · GitHub 자동수집 {as_of}']))
    row['출처'] += source_name(row, item)
    return row

def replace_months(old, fresh, covered):
    def partition(row):
        return row['지역코드'], row['거래일'][:7].replace('-', '')
    missing = ({partition(r) for r in old} & covered) - {partition(r) for r in fresh}
    if missing:
        code, month = min(missing)
        raise CollectionError(f'{code} {month}: all prior target records disappeared')
    retained = [r for r in old if partition(r) not in covered]
    return sorted(retained + fresh, key=lambda r:(r['거래일'],r['단지명'],float(r['전용면적']),int(r['거래금액(만원)'])))

def summarize(seed, rows, as_of, cutoff, coverage):
    meta = copy.deepcopy(seed)
    valid = [r for r in rows if not cancelled(r)]
    recent_start = date(cutoff.year + (cutoff.month - 4) // 12, (cutoff.month - 4) % 12 + 1, 1).isoformat()
    for candidate in meta['complexes'] + meta.get('goalComparisons', []):
        records = [r for r in valid if r['지역코드'] == candidate['code'] and r['단지명'] == candidate['n']
                   and candidate['lo'] <= float(r['전용면적']) < candidate['hi']]
        if not records:
            raise CollectionError('Missing focal complex/area: ' + candidate['n'])
        last = records[-1]['거래일']
        last_rows = [r for r in records if r['거래일'] == last]
        recent = [r for r in records if r['거래일'] >= recent_start]
        candidate.update(count=len(records), recentCount=len(recent), firstDate=records[0]['거래일'],
                         lastDate=last, lastPrices=sorted({int(r['거래금액(만원)']) for r in last_rows}),
                         lastTrades=last_rows, recentTrades=records[-8:][::-1],
                         recentMedian=statistics.median(int(r['거래금액(만원)']) for r in recent) if recent else None)
    meta.update(asOf=as_of, contractCutoff=cutoff.isoformat(), rawRows=len(rows), includedRows=len(valid),
                cancelledRows=len(rows)-len(valid), kbAsOf=seed.get('kbAsOf', seed['asOf']),
                source='국토부 상세 API → GitHub 매일 자동수집 · 2025년 이전은 기존 보존 자료',
                autoUpdated=True, automaticCoverage=coverage, baselineAsOf='2026-10-21',
                note='해제 제외·직거래 포함. 최근 6개월 매일 확인, 이전 월은 검증 자료 재사용 및 순환 점검, 동일 조건의 별도 계약 보존. 최근 30일은 신고 지연으로 불완전. KB시세·호가는 자동갱신 대상 아님.')
    meta['baselineReconciliation'] = meta.pop('reconciliation', meta.get('baselineReconciliation', {}))
    meta['collectorCodeCommit'] = os.environ.get('GITHUB_SHA', '')
    meta['collectionRunUrl'] = ('https://github.com/' + os.environ['GITHUB_REPOSITORY'] + '/actions/runs/' + os.environ['GITHUB_RUN_ID']) if os.environ.get('GITHUB_RUN_ID') else None
    return meta

def bundle_data(meta, rows):
    stream = io.StringIO(newline='')
    writer = csv.DictWriter(stream, fieldnames=COLS, lineterminator='\n')
    writer.writeheader()
    writer.writerows(rows)
    text = stream.getvalue()
    return {'schemaVersion': 1, 'generatedAt': datetime.now(KST).isoformat(),
            'csvSha256': hashlib.sha256(text.encode('utf-8')).hexdigest(),
            'snapshot': meta, 'transactionsCsv': text}

def load_previous(directory):
    path = directory/'latest.json'
    if path.exists():
        bundle = json.loads(path.read_text(encoding='utf-8'))
        text = bundle['transactionsCsv']
        if hashlib.sha256(text.encode('utf-8')).hexdigest() != bundle['csvSha256']:
            raise CollectionError('Existing bundle checksum mismatch')
        return bundle['snapshot'], list(csv.DictReader(io.StringIO(text)))
    meta = json.loads(gzip.decompress((directory/'seed-market.json.gz').read_bytes()).decode('utf-8'))
    text = gzip.decompress((directory/'seed-transactions.csv.gz').read_bytes()).decode('utf-8-sig')
    return meta, list(csv.DictReader(io.StringIO(text)))

def reuse_plan(recent, cutoff, seed, canonical, entries):
    """Return archive reads and retained coverage. All other jobs require live API."""
    today = cutoff + timedelta(days=1)
    first = date(cutoff.year + (cutoff.month - 6) // 12, (cutoff.month - 6) % 12 + 1, 1)
    tracked = {(t['code'], norm(t['n'])) for t in seed.get('trackedTargets', [])}
    changed = {code for code, _ in tracked.symmetric_difference(canonical)}
    prior = {(e['region'], e['month']): e for e in seed.get('automaticCoverage', [])}
    reads, retained, oldest = {}, {}, {}
    for job in recent:
        code, month = job
        entry = entries.get('/'.join(job))
        checked = datetime.fromisoformat(entry['checkedAt']).astimezone(KST).date() if entry else None
        if checked and checked > today:
            raise CollectionError('Archive date exceeds collection date')
        if month >= first.strftime('%Y%m'):
            if checked == today:
                reads[job] = checked.isoformat()
            continue
        prev = prior.get(job) if code not in changed else None
        previous = date.fromisoformat(prev.get('checkedOn', seed['asOf'])) if prev else None
        if checked and (not previous or checked > previous) and (today - checked).days < 30:
            reads[job] = checked.isoformat()
        elif previous and 0 <= (today - previous).days < 30:
            retained[job] = dict(prev, checkedOn=previous.isoformat())
            if previous < today:
                oldest[code] = min(oldest.get(code, (previous, job)), (previous, job))
    # Audit one older partition per region, even outside the archive footprint.
    for _, job in oldest.values():
        del retained[job]
    return reads, retained


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--refresh-start', default='2025-01')
    parser.add_argument('--archive-manifest', type=Path)
    parser.add_argument('--data-dir', type=Path, default=ROOT/'site-data')
    options = parser.parse_args()
    key = os.environ.get('MOLIT_SERVICE_KEY', '').strip()
    if not key:
        raise CollectionError('MOLIT_SERVICE_KEY is not configured')
    today = datetime.now(KST).date()
    cutoff = today - timedelta(days=1)
    seed, old = load_previous(options.data_dir)
    targets = {(c['code'], norm(c['n'])):c['n'] for c in seed['complexes']}
    extra_ranges = {(code, norm(name)): ranges for (code, name), ranges in EXTRA_TARGETS.items()
                    if (code, norm(name)) not in targets}
    targets.update({(code, norm(name)): name for code, name in EXTRA_TARGETS})
    canonical = dict(targets)
    candidates = catalog_candidates()
    include_aliases(targets, candidates)
    verified_history = {(entry['region'], entry['month'], entry['name']): entry
                        for entry in seed.get('targetHistoryCoverage', [])}
    archived = set()
    if options.archive_manifest:
        from archive_transactions import load
        archive_meta = load(options.archive_manifest.parent)
        archived = set(archive_meta['partitions'])
    historical = historical_jobs(candidates, cutoff, options.refresh_start, verified_history, archived)
    identities = {(c['code'], c['n']): c['saleIdentity'] for c in candidates if c.get('saleIdentity')}
    for candidate in candidates:
        if candidate.get('saleHistoryStart'):
            extra_ranges.pop((candidate['code'], norm(candidate['n'])), None)
    recent = [(code, month) for code in sorted({code for code, _ in canonical})
              for month in months(options.refresh_start, cutoff)]
    # Invalidate filtered rows when aliases, identities or tracked areas change.
    mapping = hashlib.sha256(json.dumps([candidates, sorted(EXTRA_TARGETS.items())],
                                        sort_keys=True).encode()).hexdigest()
    reads, retained = {}, {}
    if options.archive_manifest:
        reads, retained = reuse_plan(recent, cutoff, seed, canonical, archive_meta['partitions'])
        if seed.get('mappingHash', mapping) != mapping:
            retained.clear()
    for key_name in seed.get('pendingRefresh', []):
        retained.pop(tuple(key_name.split('/')), None)
    refresh = [job for job in recent if job not in retained]
    jobs = refresh + sorted(historical)
    print(f"Site partitions: API {len(jobs)-len(reads)}, archive {len(reads)}, retained {len(retained)}", flush=True)
    fresh, coverage = [], list(retained.values())
    deadline = time.monotonic() + 30 * 60
    def collect(job, final):
        code, month = job
        checked = reads.get(job, today.isoformat())
        if job in reads:
            path = options.archive_manifest.parent / code / (month + '.json.gz')
            items = json.loads(gzip.decompress(path.read_bytes()))['records']
        else:
            items = fetch_month(key, code, month, daily_page(deadline, (5, 15) if final else (2, 5)))
        normalized = [normalize(item,code,month,targets,checked) for item in items
                      if sale_identity_matches(item, identities.get((code, targets.get((code, norm(item.get('aptNm')))))))]
        normalized = [r for r in normalized if r and r['거래일'] <= cutoff.isoformat()]
        normalized = [r for r in normalized
                      if (r['지역코드'], norm(r['단지명'])) not in extra_ranges
                      or any(lo <= float(r['전용면적']) < hi for lo, hi in
                             extra_ranges[(r['지역코드'], norm(r['단지명']))])]
        if (code, month) in historical:
            normalized = [r for r in normalized if r['단지명'] in historical[(code, month)]]
        print(f'{code} {month}: total {len(items)}, target {len(normalized)}', flush=True)
        return normalized, {'region':code,'month':month,'apiTotalRows':len(items),'targetRows':len(normalized), 'checkedOn':checked,
                            'via':'archive' if job in reads else 'api'}
    failed = set()
    with concurrent.futures.ThreadPoolExecutor(max_workers=3) as pool:
        for final in (False, True):
            pending = {job: pool.submit(collect, job, final) for job in jobs}
            jobs = []
            for job, task in pending.items():
                try:
                    records, info = task.result()
                except TemporaryFailure as error:
                    if not final:
                        jobs.append(job)
                    else:
                        failed.add(job)
                        print(f"::warning::{job[0]}/{job[1]} not refreshed: {error}")
                    continue
                fresh.extend(records)
                coverage.append(info)
            if not jobs:
                break
    if failed and (len(coverage) == len(retained) or seed.get('mappingHash', mapping) != mapping):
        raise CollectionError('No successful refresh or incomplete mapping migration; retaining publication')
    prior = {(e['region'], e['month']): e for e in seed.get('automaticCoverage', [])}
    for job in failed:
        historical.pop(job, None)
        if job in prior:
            entry = prior[job]
            coverage.append(dict(entry, checkedOn=entry.get('checkedOn',seed['asOf'])))
    previous = [row for row in old if row['단지명'] not in historical.get(
        (row['지역코드'], row['거래일'][:7].replace('-', '')), ())]
    rows = replace_months(previous, fresh, set(refresh) - failed)
    coverage.sort(key=lambda e: (e['region'], e['month']))
    for entry in coverage:
        code, month = entry['region'], entry['month']
        for name in historical.get((code, month), ()):
            verified_history[(code, month, name)] = {'region': code, 'month': month, 'name': name}
    meta = summarize(seed, rows, today.isoformat(), cutoff, coverage)
    meta['pendingRefresh'] = sorted('/'.join(job) for job in failed)
    if failed:
        meta['note'] += f' 일부 갱신 지연 {len(failed)}개 지역·월.'
    meta['mappingHash'] = mapping
    meta['targetHistoryCoverage'] = list(verified_history.values())
    meta['trackedTargets'] = [{'code': code, 'n': name} for (code, _), name in sorted(canonical.items())]
    if meta['includedRows'] < seed['includedRows'] * .85:
        raise CollectionError('More than 15% of valid records disappeared; retaining previous publication')
    bundle = bundle_data(meta, rows)
    output = options.data_dir/'latest.json'
    temp = options.data_dir/'latest.json.tmp'
    temp.write_text(json.dumps(bundle, ensure_ascii=False, separators=(',',':')), encoding='utf-8', newline='\n')
    temp.replace(output)
    print(f'Published bundle: {meta["includedRows"]} valid / {meta["rawRows"]} raw, as of {meta["asOf"]}')

if __name__ == '__main__':
    try:
        main()
    except CollectionError as error:
        print('Collection failed: ' + str(error))
        raise SystemExit(1) from None
