from common import *
from concurrent.futures import ThreadPoolExecutor
from statistics import median
import tempfile, json
from itertools import chain

def rank(pair):
    s, first_month = pair
    with tempfile.TemporaryDirectory() as d:
        path=Path(d)/'archive.zip'
        prefix=f'data/futures/um/daily/klines/{s}/1m/'
        first=next(keys(prefix,False),None)
        monthly=next(keys(prefix.replace('/daily/','/monthly/'),False),None)
        dates=[]
        if first: dates.append(date.fromisoformat(first[-14:-4]))
        if monthly and (not dates or monthly[-11:-4] <= dates[0].isoformat()[:7]):
            if not archive(monthly,path): raise ValueError(monthly)
            row=next(row for row in rows(monthly,path) if row[0].isdigit())
            ts=int(row[0]); guard(ts)
            dates.append(datetime.fromtimestamp(ts/1000,timezone.utc).date())
        if not dates: return {'symbol':s,'first_1m_kline':None}
        first=min(dates)
        out={'symbol':s,'first_1m_kline':str(first),'days_before_seal':(SEAL-first).days}
        if s in CORE or first>date(2025,7,17): return out
        vols=[]; ranges=[]
        for period in ['2025-07','2025-08','2025-09','2025-10']+[f'2025-11-{n:02}' for n in range(1,15)]:
            mode='daily' if len(period)==10 else 'monthly'
            key=f'data/futures/um/{mode}/klines/{s}/1d/{s}-1d-{period}.zip'
            if not archive(key,path): continue
            for row in rows(key,path):
                if not row[0].isdigit(): continue
                ts=int(row[0]); guard(ts)
                dt=datetime.fromtimestamp(ts/1000,timezone.utc).date()
                if dt>SEAL-timedelta(days=120):
                    vols.append(float(row[7]))
                    ranges.append((float(row[2])-float(row[3]))/float(row[4]))
        if vols: out.update(median_daily_quote_volume=median(vols),median_daily_range=median(ranges),observations=len(vols))
        return out

CORE=json.loads(Path('core.json').read_text(encoding='utf-8-sig'))
def main():
    pairs=list(csv.reader(Path('pairs.csv').read_text(encoding='utf-8-sig').splitlines()))[1:]
    pairs.extend((s, '') for s in CORE if s not in {row[0] for row in pairs})
    with ThreadPoolExecutor(max_workers=24) as pool:
        table=list(pool.map(rank,pairs))
    eligible=sorted([r for r in table if 'median_daily_quote_volume' in r],key=lambda r:(-r['median_daily_quote_volume'],r['symbol']))[:100]
    eight=sorted(eligible,key=lambda r:(-r['median_daily_range'],r['symbol']))[:8]
    if len(eight)!=8: raise RuntimeError('incomplete ranking')
    extra=[r['symbol'] for r in eight]
    roles={}
    for r in table:
        s=r['symbol']
        if s in CORE+extra:
            role='transfer' if s in ['BLESSUSDT','COAIUSDT','JCTUSDT','UAIUSDT'] else ('training' if r.get('days_before_seal',0)>=120 else 'excluded')
            roles[s]={**r,'role':role}
    if set(roles)!=set(CORE+extra): raise ValueError('role coverage')
    for fname,obj in [('EXTRA8.json',{'symbols':extra,'ranking':eligible,'universe':table}),('COIN_ROLES.json',roles)]:
        Path(fname).write_text(json.dumps(obj))
        publish('data-v1-BTCUSDT',fname)
