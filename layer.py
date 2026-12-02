from common import *
import json, tempfile, shutil
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import duckdb

ROOT=Path('output')
KINDS={'L1':('metrics',''), 'L2':('premiumIndexKlines','1m'), 'L3':('aggTrades',''), 'L4':('bookDepth','')}
DAY=86400000
def listing(s,layer):
    kind,interval=KINDS[layer]
    prefix='/'.join(filter(None,['data/futures/um/daily',kind,s,interval]))+'/'
    return {date.fromisoformat(k[-14:-4]):k for k in keys(prefix)}

def millis(day):
    return int(datetime.combine(day,datetime.min.time(),timezone.utc).timestamp()*1000)

def source(key):
    path=ROOT/'input.zip'
    if not archive(key,path): raise FileNotFoundError(key)
    guard(key)
    with zipfile.ZipFile(path) as z, z.open(z.namelist()[0]) as f:
        first=f.readline().decode().strip().split(',')[0]
    guard(key)
    return pd.read_csv(path,header=None if first.lstrip('-').isdigit() else 0)

def transform(layer,key,day):
    df=source(key)
    if layer=='L2':
        df=df.iloc[:,:5].copy()
        df.columns=['ts','open','high','low','close']
        df.ts=df.ts.astype('int64')
    elif layer=='L1':
        df=df.rename(columns={'create_time':'ts'})
        df.ts=pd.to_datetime(df.ts,utc=True).astype('datetime64[ms, UTC]').astype('int64')
    else:
        df['ts']=pd.to_datetime(df.timestamp,utc=True).astype('datetime64[ms, UTC]').astype('int64')
        guard(int(df.ts.max()))
        if df.ts.min()<millis(day) or df.ts.max()>=millis(day)+DAY: raise ValueError('depth date mismatch')
        df['pct']=pd.to_numeric(df.percentage)
        if not df.pct.isin(list(range(-5,0))+list(range(1,6))).any(): raise ValueError('unknown levels')
        pivot=df.pivot_table(index='ts',columns='pct',values='notional',aggfunc='last').sort_index()
        start=millis(day)
        grid=pd.Index(np.arange(start,start+DAY,60000),name='ts')
        pivot=pivot.reindex(grid,method='ffill',tolerance=60000)
        data={}
        for i in range(1,6):
            b=pivot.get(-i,pd.Series(np.nan,index=grid))
            a=pivot.get(i,pd.Series(np.nan,index=grid))
            im=(b-a)/(b+a).replace(0,np.nan)
            for name,col in [('bid_notional',b),('ask_notional',a),('imbalance',im)]:
                data[f'{name}_{i}']=col
                for n in (1,5): data[f'{name}_{i}_change_{n}m']=col.diff(n)
        df=pd.DataFrame(data,index=grid).reset_index()
    guard(int(df.ts.max()))
    if df.ts.min()<millis(day) or df.ts.max()>=millis(day)+DAY: raise ValueError('wrong day')
    return {'data':df.sort_values('ts')}

def flow(key,day,warm,first,conn):
    start=millis(day)
    # Aggregate trade messages supply the OHLCV and message count. Individual fills
    # supply the trade-size distribution, since multiple fills can share a message.
    rawkey=key.replace('/aggTrades/','/trades/').replace('-aggTrades-','-trades-')
    rawpath=ROOT/'fills.zip'
    if not archive(rawkey,rawpath): raise FileNotFoundError(rawkey)
    guard(rawkey)
    with zipfile.ZipFile(rawpath) as z:
        with z.open(z.namelist()[0]) as src, open(ROOT/'fills.csv','wb') as dst: shutil.copyfileobj(src,dst)
    with open(ROOT/'fills.csv','rb') as f: header=not f.readline().split(b',')[0].isdigit()
    columns="{'id':'BIGINT','price':'DOUBLE','qty':'DOUBLE','quote':'DOUBLE','ts':'BIGINT','maker':'BOOLEAN'}"
    conn.execute(f"create or replace temp view fills as select * from read_csv('output/fills.csv',header={str(header).lower()},columns={columns})")
    lo,hi=conn.sql('select min(ts),max(ts) from fills').fetchone()
    guard(int(hi))
    if lo<start or hi>=start+DAY: raise ValueError('fills outside day')
    history=sorted((ROOT/'hist').glob('*.parquet'))
    for f in history:
        if date.fromisoformat(f.stem)<day-timedelta(days=30): f.unlink()
    history=sorted((ROOT/'hist').glob('*.parquet'))
    threshold=None
    if history and not warm:
        # Exact linear percentile via order statistics on a frequency table.
        q="""with v as (select notional,sum(n)::bigint n from read_parquet('output/hist/*.parquet') group by 1),
          c as (select *,sum(n) over(order by notional) k,sum(n) over() total from v),
          p as (select *, (total-1)*0.99 pos from c)
          select min(notional) filter(where k>floor(pos))*(1-max(pos-floor(pos)))+
                 min(notional) filter(where k>ceil(pos))*max(pos-floor(pos)) from p"""
        threshold=conn.sql(q).fetchone()[0]
    if not warm:
        if threshold is None:
            compare='quantile_cont(quote,0.99) over(order by ts,id rows between unbounded preceding and 1 preceding)'
        else: compare=str(float(threshold))
        fills=conn.sql(f"""with x as (select *,{compare} cutoff from fills)
          select ts//1000*1000 as ts,count(*) trade_count,max(quote) largest_single_trade_notional,
          sum(case when quote>cutoff and not maker then quote else 0 end) large_trade_buy_notional,
          sum(case when quote>cutoff and maker then quote else 0 end) large_trade_sell_notional
          from x group by 1 order by 1""").df()
    file=ROOT/'hist'/(str(day)+'.parquet')
    conn.execute(f"copy (select quote notional,count(*) n from fills group by 1) to '{file.as_posix()}' (format parquet,compression zstd)")
    (ROOT/'fills.csv').unlink(); rawpath.unlink()
    if warm: return {}
    df=source(key)
    df=df.iloc[:,:7].copy()
    df.columns=['id','price','qty','first_id','last_id','ts','maker']
    guard(int(df.ts.max()))
    if df.ts.min()<start or df.ts.max()>=start+DAY: raise ValueError('aggTrades outside day')
    df=df.sort_values(['ts','id'])
    df['ts']=df.ts//1000*1000
    df['quote_volume']=df.price*df.qty
    df['taker_buy_volume']=df.qty.where(~df.maker,0)
    df['taker_sell_volume']=df.qty.where(df.maker,0)
    bars=df.groupby('ts',sort=True).agg(open=('price','first'),high=('price','max'),low=('price','min'),close=('price','last'),volume=('qty','sum'),quote_volume=('quote_volume','sum'),taker_buy_volume=('taker_buy_volume','sum'),taker_sell_volume=('taker_sell_volume','sum'),aggregated_trade_count=('id','count'))
    bars=bars.join(fills.set_index('ts'),how='outer')
    if bars.isna().any().any(): raise ValueError('individual and aggregated trades cover different seconds')
    bars['delta']=bars.taker_buy_volume-bars.taker_sell_volume
    bars['warmup']=int((day-first).days<30)
    bars['vwap']=bars.quote_volume/bars.volume
    out={'1s':bars.reset_index()}
    for n in (5,15,30,60):
        ag={c:'sum' for c in bars if c not in ('open','high','low','close','vwap','warmup','largest_single_trade_notional')}
        ag.update(open='first',high='max',low='min',close='last',largest_single_trade_notional='max',warmup='max')
        g=bars.groupby(bars.index//(1000*n)*(1000*n)).agg(ag).reindex(pd.Index(range(start,start+DAY,n*1000),name='ts'))
        g['close']=g.close.ffill()
        for c in ('open','high','low'): g[c]=g[c].fillna(g.close)
        for c in ag:
            if c not in ('open','high','low','close','warmup'): g[c]=g[c].fillna(0)
        g['warmup']=int((day-first).days<30)
        g['vwap']=g.quote_volume/g.volume.replace(0,np.nan)
        out['1m' if n==60 else f'{n}s']=g.reset_index()
    return out

def sha256_file(f):
    with open(f,'rb') as src: return hashlib.file_digest(src,'sha256').hexdigest()
def dumpcsv(path,fields,rows):
    with path.open('w',newline='') as f:
        w=csv.DictWriter(f,fieldnames=fields);w.writeheader();w.writerows(rows)

def main():
    s,layer,beg,end=os.environ['UNIT'].split(':')
    begin=date.fromisoformat(beg);end=date.fromisoformat(end);guard(end)
    ROOT.mkdir(exist_ok=True);(ROOT/'hist').mkdir(exist_ok=True)
    tag='data-v1-'+s
    suffix=os.environ['GITHUB_RUN_ID']+'_'+os.environ.get('GITHUB_RUN_ATTEMPT','1')
    ident=f'{s}_{layer}_{beg}_{end}_{suffix}'
    dates=listing(s,layer)
    first1=date.fromisoformat(json.loads(Path('starts.json').read_text(encoding='utf-8-sig'))[s]) if Path('starts.json').exists() and s in json.loads(Path('starts.json').read_text(encoding='utf-8-sig')) else begin
    start=max(begin,first1)
    work_start=max(first1,start-timedelta(days=30)) if layer=='L3' else start
    conn=duckdb.connect()
    conn.execute("set memory_limit='3GB'")
    conn.execute("set threads=2")
    gaps=[]; assets=[]; writers={}; current_month=None
    cumulative=0.0
    def flush():
        for freq,(writer,path,n,lo,hi) in writers.items():
            writer.close()
            if path.stat().st_size>1_900_000_000: raise RuntimeError('oversized month')
            sha=sha256_file(path);publish(tag,path)
            assets.append({'freq':freq,'url':f"https://github.com/{os.environ['GITHUB_REPOSITORY']}/releases/download/{tag}/{path.name}",'rows':n,'sha256':sha,'first_ts':lo,'last_ts':hi})
            path.unlink()
        writers.clear()
    d=work_start
    while d<=end:
        guard(d)
        if d.month!=current_month:
            flush();current_month=d.month
        key=dates.get(d)
        if key is None:
            if d>=start: gaps.append([str(d),'MISSING',0,'no daily archive'])
        else:
            warm=d<start
            data=flow(key,d,warm,first1,conn) if layer=='L3' else transform(layer,key,d)
            if not warm:
                for freq,df in data.items():
                    if freq=='1m' and layer=='L3':
                        df['cumulative_delta']=df.delta.cumsum()+cumulative
                        cumulative=float(df.cumulative_delta.iloc[-1])
                    table=pa.Table.from_pandas(df,preserve_index=False)
                    if freq not in writers:
                        path=ROOT/f'{ident}_{d:%Y%m}_{freq}.parquet'
                        writers[freq]=[pq.ParquetWriter(path,table.schema,compression='zstd'),path,0,int(df.ts.min()),0]
                    item=writers[freq];item[0].write_table(table)
                    item[2]+=len(df);item[4]=int(df.ts.max())
                gaps.append([str(d),'PRESENT',len(next(iter(data.values()))),''])
        d+=timedelta(days=1)
    flush()
    present=sum(x[1]=='PRESENT' for x in gaps)
    record={'symbol':s,'layer':layer,'year':begin.year,'asset_urls':json.dumps([a['url'] for a in assets]),'rows':sum(a['rows'] for a in assets),'first_ts':min((a['first_ts'] for a in assets),default=''),'last_ts':max((a['last_ts'] for a in assets),default=''),'sha256':json.dumps([a['sha256'] for a in assets]),'days_expected':len(gaps),'days_present':present}
    files=[]
    path=ROOT/f'manifest_{ident}.csv';dumpcsv(path,list(record),[record]);files.append(path)
    path=ROOT/f'gaps_{ident}.csv'
    with path.open('w',newline='') as f:
        w=csv.writer(f);w.writerow(['symbol','layer','date','status','rows','reason']);w.writerows(([s,layer]+g for g in gaps))
    files.append(path)
    for path in files:publish(tag,path)
