from common import *
import ctypes
import numpy as np
import pandas as pd
import zipfile, shutil
import pyarrow.parquet as pq

class AmbiguousFillIDs(ValueError):
    pass

def expand(key,archive_name,conn,view,schema):
    zpath=Path('output')/(archive_name+'.zip')
    if not archive(key,zpath): raise FileNotFoundError(key)
    guard(key)
    target=Path('output')/(archive_name+'.csv')
    with zipfile.ZipFile(zpath) as z, z.open(z.namelist()[0]) as src, target.open('wb') as out:
        shutil.copyfileobj(src,out)
    zpath.unlink()
    guard(key)
    with target.open('rb') as f:header=not f.readline().split(b',')[0].isdigit()
    columns='{'+','.join(f"'{k}':'{v}'" for k,v in schema)+'}'
    conn.execute(f"create or replace temp view {view} as select * from read_csv('{target.as_posix()}', header={str(header).lower()},columns={columns})")
    return target

def previous(s,start,first):
    # The exchange's settled daily kline has the same base-volume and taker-buy
    # definition as trade delta. Its prefix gives each independent shard a seed.
    if start<=first: return 0.0,None
    d=first.replace(day=1);delta=0.;last=None;seen=set()
    while d<start:
        n=calendar.monthrange(d.year,d.month)[1]
        monthly=d+timedelta(days=n-1)<start
        periods=[str(d)[:7]] if monthly else [str(d+timedelta(days=i)) for i in range((start-d).days)]
        for p in periods:
            mode='monthly' if len(p)==7 else 'daily'
            k=f'data/futures/um/{mode}/klines/{s}/1d/{s}-1d-{p}.zip'
            path=Path('output/seed.zip')
            if not archive(k,path):
                if monthly:
                    for i in range(n):
                        day=d+timedelta(days=i)
                        if day<first:continue
                        dk=f'data/futures/um/daily/klines/{s}/1d/{s}-1d-{day}.zip'
                        if not archive(dk,path):continue
                        for r in rows(dk,path):
                            if r[0].isdigit():
                                guard(int(r[0]));delta+=2*float(r[9])-float(r[5]);last=float(r[4]);seen.add(day)
                continue
            for r in rows(k,path):
                if not r[0].isdigit():continue
                ts=int(r[0]);guard(ts)
                day=datetime.fromtimestamp(ts/1000,timezone.utc).date()
                if first<=day<start:
                    if day in seen: raise ValueError('duplicate prefix day')
                    seen.add(day);delta+=2*float(r[9])-float(r[5]);last=float(r[4])
        d+=timedelta(days=n)
    if len(seen)!=(start-first).days:raise ValueError('incomplete cumulative delta prefix')
    return delta,last

def flow(key,day,warm,first,conn,last_close):
    start=int(datetime.combine(day,datetime.min.time(),timezone.utc).timestamp()*1000)
    rawkey=key.replace('/aggTrades/','/trades/').replace('-aggTrades-','-trades-')
    path=expand(rawkey,'fills',conn,'fills',zip('id price qty quote ts maker'.split(),'BIGINT DOUBLE DOUBLE DOUBLE BIGINT BOOLEAN'.split()))
    lo,hi=conn.execute('select min(ts),max(ts) from fills').fetchall()[0];guard(int(hi))
    if lo<start or hi>=start+86400000:raise ValueError('raw day mismatch')
    frame=conn.sql('select id,ts,quote from fills order by ts,id').df()
    if not frame.id.is_unique:
        raise AmbiguousFillIDs(f'{day}: {len(frame)} source rows, {frame.id.nunique()} distinct trade IDs')
    hist=Path('output/hist')
    limit=day-timedelta(days=30)
    for f in hist.glob('*.parquet'):
        if date.fromisoformat(f.stem.split('_')[0])<limit:f.unlink()
    if not warm:
        prior=conn.sql("select quote,sum(n)::bigint n from read_parquet('output/hist/*_counts.parquet') group by 1 order by 1").df() if any(hist.glob('*_counts.parquet')) else pd.DataFrame({'quote':[],'n':[]})
        expfile=hist/(str(limit)+'_events.parquet')
        expired=pd.read_parquet(expfile) if expfile.exists() else pd.DataFrame({'ts':[],'quote':[]})
        quotes=frame.quote.to_numpy(np.float64);values=np.union1d(prior.quote.to_numpy(np.float64),quotes)
        counts=np.zeros(len(values),dtype='int64');counts[np.searchsorted(values,prior.quote)]=prior.n.to_numpy(np.int64)
        result=np.zeros(len(frame),dtype='uint8')
        ts=frame.ts.to_numpy(np.int64); idx=np.searchsorted(values,quotes).astype('int64'); ex_ts=expired.ts.to_numpy(np.int64); ex_idx=np.searchsorted(values,expired.quote).astype('int64')
        fn=ctypes.CDLL('./orderstats.so').classify
        arrays=[values,counts,ts,idx,ex_ts,ex_idx,result]
        vals=[ctypes.c_void_p(a.ctypes.data) for a in arrays]
        fn(ctypes.c_int64(len(values)),ctypes.c_int64(len(ts)),ctypes.c_int64(len(ex_ts)),*vals)
        labels=pd.DataFrame({'id':frame.id,'large':result})
        conn.register('labels',labels)
        bars=conn.sql("""select ts//1000*1000 as bar,first(price order by ts,id) AS px_open,max(price) AS px_high,min(price) AS px_low,last(price order by ts,id) AS px_close,
          sum(qty) volume,sum(quote) quote_volume,sum(if(maker,0,qty)) taker_buy_volume,sum(if(maker,qty,0)) taker_sell_volume,
          count(*) trade_count,max(quote) largest_single_trade_notional,sum(if(not maker and large=1,quote,0)) large_trade_buy_notional,
          sum(if(maker and large=1,quote,0)) large_trade_sell_notional from fills join labels using(id) group by 1 order by 1""").df().rename(columns={'bar':'ts','px_open':'open','px_high':'high','px_low':'low','px_close':'close'}).set_index('ts')
        conn.unregister('labels')
    frame[['ts','quote']].to_parquet(hist/(str(day)+'_events.parquet'),compression='zstd',index=False)
    countsfile=(hist/(str(day)+'_counts.parquet')).as_posix()
    conn.execute(f"copy (select quote,count(*) n from fills group by 1) to '{countsfile}' (format parquet,compression zstd)")
    path.unlink()
    if warm:return {},last_close
    aggpath=expand(key,'agg',conn,'messages',zip('id price qty first_id last_id ts maker'.split(),'BIGINT DOUBLE DOUBLE BIGINT BIGINT BIGINT BOOLEAN'.split()))
    lo,hi=conn.execute('select min(ts),max(ts) from messages').fetchall()[0];guard(int(hi))
    if lo<start or hi>=start+86400000:raise ValueError('agg day mismatch')
    msgs=conn.sql('select ts//1000*1000 t,count(*) n from messages group by 1').df().set_index('t').n
    aggpath.unlink()
    message_only=msgs[~msgs.index.isin(bars.index)].rename('aggregated_trade_count').rename_axis('ts').reset_index()
    bars['aggregated_trade_count']=msgs.reindex(bars.index,fill_value=0)
    bars['delta']=bars.taker_buy_volume-bars.taker_sell_volume
    bars['vwap']=bars.quote_volume/bars.volume
    bars['warmup']=int((day-first).days<30)
    out={'1s':bars.reset_index()}
    if not message_only.empty:out['messages_only']=message_only
    for n in (5,15,30,60):
        ag={c:'sum' for c in bars if c not in ('open','high','low','close','vwap','warmup','largest_single_trade_notional')}
        ag.update(open='first',high='max',low='min',close='last',largest_single_trade_notional='max',warmup='max')
        g=bars.groupby(bars.index//(1000*n)*(1000*n)).agg(ag).reindex(pd.Index(range(start,start+86400000,n*1000),name='ts'))
        g['aggregated_trade_count']=msgs.groupby(msgs.index//(1000*n)*(1000*n)).sum().reindex(g.index,fill_value=0)
        g['close']=g.close.ffill()
        if last_close is not None:g['close']=g.close.fillna(last_close)
        for c in ('open','high','low'): g[c]=g[c].fillna(g.close)
        for c in ag:
            if c not in ('open','high','low','close','warmup'):g[c]=g[c].fillna(0)
        g['warmup']=int((day-first).days<30)
        g['vwap']=g.quote_volume/g.volume.replace(0,np.nan)
        out['1m' if n==60 else f'{n}s']=g.reset_index()
    return out,float(bars.close.iloc[-1])
