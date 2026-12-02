from common import *
import json, tempfile, shutil
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import duckdb
from flow import flow,previous,AmbiguousFillIDs
DEPTH_TAIL=None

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
    global DEPTH_TAIL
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
        if DEPTH_TAIL is not None:pivot=pd.concat([DEPTH_TAIL,pivot]).sort_index()
        DEPTH_TAIL=pivot.tail(150).copy()
        grid=pd.Index(np.arange(start-5*60000,start+DAY,60000),name='ts')
        pivot=pivot.reindex(grid,method='ffill',tolerance=60000)
        data={}
        for i in range(1,6):
            b=pivot.get(-i,pd.Series(np.nan,index=grid))
            a=pivot.get(i,pd.Series(np.nan,index=grid))
            im=(b-a)/(b+a).replace(0,np.nan)
            for name,col in [('bid_notional',b),('ask_notional',a),('imbalance',im)]:
                data[f'{name}_{i}']=col
                for n in (1,5): data[f'{name}_{i}_change_{n}m']=col.diff(n)
        df=pd.DataFrame(data,index=grid).loc[start:].reset_index()
    guard(int(df.ts.max()))
    if df.ts.min()<millis(day) or df.ts.max()>=millis(day)+DAY: raise ValueError('wrong day')
    return {'data':df.sort_values('ts')}


def listing_raw(s):
    return [date.fromisoformat(k[-14:-4]) for k in keys(f'data/futures/um/daily/trades/{s}/')]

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
    work_start=max(first1,start-timedelta(days=30)) if layer=='L3' else max(first1,start-timedelta(days=1)) if layer=='L4' else start
    conn=duckdb.connect()
    conn.execute("set memory_limit='3GB'")
    conn.execute("set threads=2")
    gaps=[]; assets=[]; writers={}; current_month=None
    cumulative,last_close=previous(s,start,first1) if layer=='L3' else (0.0,None)
    raw_days=set(listing_raw(s)) if layer=='L3' else set()
    bad_history=set()
    cumulative_valid=True
    def flush():
        for freq,(writer,path,n,lo,hi) in writers.items():
            writer.close()
            if path.stat().st_size>1_900_000_000: raise RuntimeError('oversized month')
            sha=sha256_file(path)
            # Keep immutable per-asset statistics with the upload, including when
            # a later month cannot finish and the annual receipt stays absent.
            publish(tag,f'{path}#rows={n} first_ts={lo} last_ts={hi} sha256={sha}')
            assets.append({'freq':freq,'url':f"https://github.com/{os.environ['GITHUB_REPOSITORY']}/releases/download/{tag}/{path.name}",'rows':n,'sha256':sha,'first_ts':lo,'last_ts':hi})
            path.unlink()
        writers.clear()
    d=work_start
    while d<=end:
        guard(d)
        if d.month!=current_month and layer=='L3':
            flush();current_month=d.month
        key=dates.get(d)
        if key is None or layer=='L3' and d not in raw_days:
            if layer=='L3':
                bad_history.add(d)
                if d>=start:cumulative_valid=False
            if d>=start: gaps.append([str(d),'MISSING',0,'no daily archive'])
        else:
            warm=d<start
            if layer=='L3':
                try:
                    data,last_close=flow(key,d,warm,first1,conn,last_close)
                except AmbiguousFillIDs as exc:
                    bad_history.add(d)
                    if not warm:
                        cumulative_valid=False
                        gaps.append([str(d),'SOURCE_INTEGRITY_FAILED',0,str(exc)])
                    last_close=None
                    d+=timedelta(days=1)
                    continue
                for df in data.values():df['history_gap']=int(any(d-timedelta(days=30)<=g<d for g in bad_history))
            else:data=transform(layer,key,d)
            if not warm:
                for freq,df in data.items():
                    if freq=='1m' and layer=='L3':
                        df['cumulative_delta']=df.delta.cumsum()+cumulative if cumulative_valid else np.nan
                        cumulative=float(df.cumulative_delta.iloc[-1])
                    for col in df.columns:
                        if col=='symbol':df[col]=df[col].astype('string')
                        elif col in ('ts','trade_count','aggregated_trade_count','history_gap','warmup'):df[col]=df[col].astype('int64')
                        else:df[col]=pd.to_numeric(df[col],errors='raise').astype('float64')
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
