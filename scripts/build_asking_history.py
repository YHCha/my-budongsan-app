"""Build daily public asking history solely from published summary commits."""
import json, subprocess, re
from datetime import datetime, timezone, timedelta
from pathlib import Path
from statistics import median

source = 'site-data/asking/summary.json'
output = Path('site-data/asking/history.json')
def git(*args):
    return subprocess.check_output(['git', *args])

def price(obj):
    value = (obj or {}).get('priceWon')
    return value if type(value) is int and value > 0 else None

def build():
    daily = {}
    for sha in git('log','--reverse','--format=%H','--',source).decode().split():
        data = json.loads(git('show',sha+':'+source))
        for cid, profiles in data['targets'].items():
            for area, profile in profiles.items():
                for record in (profile.get('current'), profile.get('lastAttempt')):
                    if not record or record.get('status') not in ('ok','partial','no_listings'):
                        continue
                    when = datetime.fromisoformat(record['observedAt']).astimezone(timezone(timedelta(hours=9)))
                    listings = {}
                    prices = []
                    for item in record.get('listings') or []:
                        value = price(item)
                        if not value:
                            continue
                        match = re.fullmatch(r'https://fin.land.naver.com/articles/(\d+)',item.get('detailUrl') or '')
                        if match:
                            if match[1] in listings:
                                continue
                            listings[match[1]] = value
                        prices.append(value)
                    low = price(record.get('lowestAskingPrice')) or min(prices,default=None)
                    move = price((record.get('moveInSearch') or {}).get('offer')) or price(record.get('lowestMoveInPrice'))
                    if record['status']=='no_listings':
                        low,move,prices,listings = None,None,[],{}
                    elif not low and not move:
                        continue
                    day = when.date().isoformat()
                    series = daily.setdefault(cid+'/'+area,{})
                    if day not in series or when >= series[day][0]:
                        series[day]=(when,[day,low,move,median(sorted(prices)[:5]) if len(prices)>=5 else None,
                            record['status'],listings,(record.get('moveInSearch') or {}).get('status')])
    result={key:[days[d][1] for d in sorted(days)] for key,days in daily.items()}
    if output.exists() and not set(json.loads(output.read_bytes())).issubset(result):
        raise ValueError('Incomplete Git history')
    output.write_text(json.dumps(result,sort_keys=True,separators=(',',':'))+'\n',encoding='utf8')
    print(len(result),sum(map(len,result.values())),output.stat().st_size)
if __name__=='__main__':
    build()
