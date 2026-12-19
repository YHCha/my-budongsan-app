"""Build the expanded Site feed from validated archive + current full-month refresh."""
import argparse
import csv
from datetime import date, datetime
import gzip
import hashlib
import io
import json
import os
from pathlib import Path

import archive_transactions as archive
from update_site_transactions import COLS, CollectionError, KST, cancelled, norm, normalize, load_previous, include_aliases, source_name, sale_identity_matches, observed_profiles

ROOT = Path(__file__).resolve().parents[1]
MAX_FEED = 20 * 1024 * 1024

def build(directory, data_dir, archive_commit=''):
    manifest = archive.load(directory)
    catalog = json.loads((data_dir/'candidate-catalog.json').read_text(encoding='utf-8'))
    meta, current = load_previous(data_dir)
    targets = {(c['code'], norm(c['n'])): c['n'] for c in catalog['candidates'] if c.get('n') and c.get('code')}
    canonical = dict(targets)
    include_aliases(targets, catalog['candidates'])
    history = {(c['region'], c['month'], c['name']) for c in meta.get('targetHistoryCoverage', [])}
    identities = {(c['code'], c['n']): c['saleIdentity'] for c in catalog['candidates'] if c.get('saleIdentity')}
    coverage = {(c['region'], c['month']) for c in meta.get('automaticCoverage', [])}
    refreshed = {(t['code'], norm(t['n'])) for t in meta.get('trackedTargets', [])}
    if not refreshed:  # Older feed: infer only observed names, never assume new targets were refreshed.
        refreshed = {(r['지역코드'], norm(r['단지명'])) for r in current}
    cutoff = meta['contractCutoff']
    rows = [r for r in current if r['거래일'] < archive.START+'-01'
            and (r['지역코드'], norm(r['단지명'])) in canonical]
    # Each archived partition replaces the historical month multiset; no deduplication.
    for key, entry in sorted(manifest['partitions'].items()):
        code, month = key.split('/')
        payload = json.loads(gzip.decompress((directory/(key+'.json.gz')).read_bytes()))
        for item in payload['records']:
            target = (code, norm(item.get('aptNm')))
            name = targets.get(target)
            if ((code, norm(name)) in refreshed and (code, month) in coverage) or (code, month, name) in history:
                continue
            if not sale_identity_matches(item, identities.get((code, name))):
                continue
            row = normalize(item, code, month, targets, entry['checkedAt'][:10])
            if row and row['거래일'] <= cutoff:
                row['출처'] = '국토부 상세 API 아카이브 · 확인 '+entry['checkedAt'][:10]+source_name(row,item)
                rows.append(row)
    rows.extend(r for r in current if r['거래일'] >= archive.START+'-01'
                and (r['지역코드'], norm(r['단지명'])) in canonical
                and ((r['지역코드'], r['거래일'][:7].replace('-','')) in coverage
                     or (r['지역코드'], r['거래일'][:7].replace('-',''), r['단지명']) in history)
                and (r['지역코드'], norm(r['단지명'])) in refreshed)
    rows.sort(key=lambda r:(r['거래일'], r['지역코드'], r['단지명'], float(r['전용면적']), int(r['거래금액(만원)'])))
    observed = {}
    for row in rows:
        key = (row['지역코드'], row['단지명'])
        observed.setdefault(key, set()).add(float(row['전용면적']))
    for candidate in catalog['candidates']:
        if candidate.get('landmark'):
            areas = observed.get((candidate['code'], candidate['n']), ())
            candidate['profiles'] = observed_profiles(candidate['profiles'], areas)
    stream = io.StringIO(newline='')
    writer = csv.DictWriter(stream, fieldnames=COLS, lineterminator='\n')
    writer.writeheader(); writer.writerows(rows)
    text = stream.getvalue()
    bundle = {'schemaVersion':1,'asOf':meta['asOf'],'contractCutoff':cutoff,'generatedAt':datetime.now(KST).isoformat(),
              'pendingRefresh':meta.get('pendingRefresh', []), 'catalog':catalog,'transactionsCsv':text,'csvSha256':hashlib.sha256(text.encode()).hexdigest(),
              'rawRows':len(rows),'includedRows':sum(not cancelled(r) for r in rows),
              'cancelledRows':sum(cancelled(r) for r in rows),
              'archive':{'commit':archive_commit,'completedPartitions':manifest['completedPartitions'],
                         'expectedPartitions':manifest['expectedPartitions'],'backfillComplete':manifest['backfillComplete'],
                         'checkedAtMin':min(e['checkedAt'] for e in manifest['partitions'].values()),
                         'checkedAtMax':max(e['checkedAt'] for e in manifest['partitions'].values())},
              'refreshedTargets':len(refreshed),'collectionRunUrl':meta.get('collectionRunUrl'),
              'note':'해제 원자료 보존·분석 제외, 직거래 포함, 별도 계약 중복제거 없음. 2020년부터 아카이브, 최근 6개월 일일 확인, 과거 자료 순환 점검. 최근 30일 신고 지연. KB·호가 별도.'}
    # Every focal candidate must have its exact observed focus type. No fabricated zero series.
    for candidate in catalog['candidates']:
        if candidate['tier'] != 'core': continue
        p=next(p for p in candidate['profiles'] if p['id']==candidate['focus'])
        if not any(r['지역코드']==candidate['code'] and r['단지명']==candidate['n']
                   and p['lo']<=float(r['전용면적'])<p['hi'] and not cancelled(r) for r in rows):
            raise CollectionError(f"Missing verified core complex/area: {candidate['code']} {candidate['n']} {candidate['focus']}sqm")
    data = json.dumps(bundle,ensure_ascii=False,separators=(',',':')).encode()
    if len(data)>MAX_FEED: raise CollectionError('Analysis feed size budget exceeded')
    output = data_dir/'analysis.json'
    temp = output.with_suffix('.tmp'); temp.write_bytes(data); temp.replace(output)
    return bundle

if __name__ == '__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('--archive-dir',type=Path,required=True)
    parser.add_argument('--data-dir',type=Path,default=ROOT/'site-data')
    parser.add_argument('--archive-commit',default='')
    args=parser.parse_args()
    try:
        result=build(args.archive_dir,args.data_dir,args.archive_commit)
        print(f"Analysis feed verified: {result['rawRows']} raw / {result['includedRows']} valid")
    except CollectionError as error:
        print(f'Analysis feed validation failed: {error}; retaining previous publication.')
        raise SystemExit(1) from None
    except Exception:
        print('Analysis feed build failed; do not publish either Site bundle.')
        raise SystemExit(1) from None
