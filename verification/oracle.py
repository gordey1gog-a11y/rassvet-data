"""Rebuild one sampled common L1/L3 month with SQL over individual archive records."""
from collections import defaultdict
from datetime import date, datetime
from pathlib import Path
import tempfile

import duckdb
import numpy as np
import pandas as pd

from check import (AGG, AUDIT, DAY, archive_days_present, KLINE, TRADES, common, csv_archive, frame,
                   hashlib, freeze, inventory, materialize, month_end, sampled, utc_ms)


def hash_rows(df, digest):
    cols=sorted(df.columns)
    normalized=df.loc[:,cols].sort_values(cols,kind="stable").copy()
    for c in cols:
        if pd.api.types.is_numeric_dtype(normalized[c]):
            normalized[c]=normalized[c].astype("float64")
            normalized.loc[normalized[c].abs()<0.5e-9,c]=0.
    payload=normalized.to_csv(index=False,header=False,na_rep="NA",float_format="%.9f",lineterminator="\n")
    digest.update(payload.encode())


def initial_observations(con,temp,sym,m):
    prefix=f"data/futures/um/monthly/klines/{sym}/1m/"
    first_key=next(common.keys(prefix,False),None)
    daily_prefix=prefix.replace("/monthly/","/daily/")
    first_day=next(common.keys(daily_prefix,False),None)
    starts=[]
    if first_day:
        starts.append(date.fromisoformat(first_day[-14:-4]))
    if first_key:
        p=first_key[-11:-4]
        src=csv_archive(temp,sym,"klines",p,"1m")
        frame(con,src,KLINE,month_end(date.fromisoformat(p+"-01")),"k")
        starts.append(datetime.utcfromtimestamp(con.execute("select min(ts) from k").fetchone()[0]/1000).date())
    if not starts: raise ValueError("first kline absent")
    first=min(starts)
    total=0.;last=None;d=first.replace(day=1)
    while d<m:
        src=csv_archive(temp,sym,"klines",str(d)[:7],"1m")
        if src is None: raise ValueError(f"prior 1m cumulative baseline missing {sym} {d}")
        frame(con,src,KLINE,month_end(d),"k")
        lo,hi,delta,last=con.execute("select min(ts),max(end_ts),sum(2*buy_qty-volume),last(close order by ts) from k").fetchone()
        common.guard(hi)
        if lo<utc_ms(d) or hi>=utc_ms(month_end(d)+DAY):raise ValueError("kline timestamp outside declared month")
        total+=delta; d=month_end(d)+DAY
    return first,total,last


def validate_period(con,table,day):
    lo,hi=con.execute(f"select min(ts),max(ts) from {table}").fetchone()
    common.guard(hi)
    if lo<utc_ms(day) or hi>=utc_ms(day+DAY):
        raise ValueError("input timestamp outside declared UTC day")


def rebuild(con,temp,sym,d,first,cum,previous_close,emit,clock):
    start=utc_ms(d); end=utc_ms(d+DAY)
    src=csv_archive(temp,sym,"trades",str(d))
    if src is None:raise ValueError(f"individual fills absent {d}")
    frame(con,src,TRADES,d,"tr")
    src.unlink()
    validate_period(con,"tr",d)
    records=con.execute("select id,ts,quote from tr order by ts,id").df()
    records["large"]=clock.labels(records.ts,records.quote)
    if not emit:
        con.execute("drop table tr")
        return {},cum,previous_close
    con.register("flags",records[["id","large"]])
    src=csv_archive(temp,sym,"aggTrades",str(d))
    if src is None:raise ValueError(f"aggregate trades absent {d}")
    frame(con,src,AGG,d,"agg")
    src.unlink()
    validate_period(con,"agg",d)
    warm=int((d-first).days<30)
    sec=con.execute("""with raw as (select ts//1000*1000 as bucket,
          first(price order by ts,id) AS "open",max(price) AS "high",min(price) AS "low",last(price order by ts,id) AS "close",
          fsum(qty) volume,fsum(quote) quote_volume,fsum(if(maker,0,qty)) taker_buy_volume,
          fsum(if(maker,qty,0)) taker_sell_volume, count(*) trade_count,
          max(quote) largest_single_trade_notional,fsum(if(large and not maker,quote,0)) large_trade_buy_notional,
          fsum(if(large and maker,quote,0)) large_trade_sell_notional
          from tr join flags using(id) group by 1
        ), messages as (select ts//1000*1000 bucket,count(*) n from agg group by 1)
        select r.bucket ts,r.* exclude(bucket),coalesce(n,0) aggregated_trade_count,
        taker_buy_volume-taker_sell_volume delta,? warmup,quote_volume/volume vwap
        from raw r left join messages m using(bucket) order by ts""",[warm]).df()
    con.unregister("flags")
    con.register("sec",sec)
    orphan=con.execute("""select ts//1000*1000 as ts,count(*) aggregated_trade_count from agg
            where ts//1000*1000 not in (select ts from sec) group by 1 order by 1""").df()
    result={"1s":sec,"messages_only":orphan}
    for size,name in [(5000,"5s"),(15000,"15s"),(30000,"30s"),(60000,"1m")]:
        agg=con.execute(f"""with reduced as (
              select ts//{size}*{size} ts,first(open order by ts) o,max(high) h,min(low) l,
               last(close order by ts) c,sum(volume) vol,sum(quote_volume) q,sum(taker_buy_volume) b,
               sum(taker_sell_volume) s,sum(trade_count) t,
               max(largest_single_trade_notional) biggest,sum(large_trade_buy_notional) lb,
               sum(large_trade_sell_notional) ls from sec group by 1
            ),message_counts as (select ts//{size}*{size} ts,count(*) a from agg group by 1),
            grid as (select range ts from range({start},{end},{size})),
            aligned as (select g.ts,r.* exclude(ts),mc.a,coalesce(last_value(c ignore nulls)
              over(order by g.ts rows unbounded preceding),?) p from grid g left join reduced r using(ts) left join message_counts mc using(ts))
            select ts,coalesce(o,p) AS "open",coalesce(h,p) AS "high",coalesce(l,p) AS "low",coalesce(c,p) AS "close",
               coalesce(vol,0) volume,coalesce(q,0) quote_volume,coalesce(b,0) taker_buy_volume,
               coalesce(s,0) taker_sell_volume,coalesce(a,0) aggregated_trade_count,
               coalesce(t,0) trade_count,coalesce(biggest,0) largest_single_trade_notional,
               coalesce(lb,0) large_trade_buy_notional,coalesce(ls,0) large_trade_sell_notional,
               coalesce(b-s,0) delta,{warm} warmup,q/nullif(vol,0) vwap from aligned order by ts""",[previous_close]).df()
        if name=="1m":
            agg["cumulative_delta"]=cum+agg.delta.cumsum()
            cum=float(agg.cumulative_delta.iloc[-1])
        result[name]=agg
    con.unregister("sec")
    return result,cum,float(sec.close.iloc[-1])


def select_month(symbols):
    entries={}
    for sym in symbols:
        inv=inventory(sym)
        entries.update({(sym,d):layers for d,layers in inv.items() if "L1" in layers and "L3" in layers})
    options=sampled(entries,len(entries),"replication")
    AUDIT.update(sampling_frame_coin_months=len(options),seed="RASSVET Night DATA 20261202 A16 independent verification")
    with tempfile.TemporaryDirectory() as tmp:
        cache={};temp=Path(tmp)
        for sym,d in options:
            layers=entries[sym,d]
            if all(archive_days_present(layers[layer],d,temp,cache) for layer in ("L1","L3")):
                return sym,d,layers
    raise ValueError("no finished coin-month common to L1 and L3")


def run(symbols,select_only=False):
    def choose():
        sym,m,assets=select_month(symbols)
        return dict(symbol=sym,month=str(m),assets=assets,eligible=AUDIT["sampling_frame_coin_months"])
    receipt=freeze("audit_sample_20261202_independent.json","BTCUSDT",choose)
    sym=receipt["symbol"];m=date.fromisoformat(receipt["month"]);assets=receipt["assets"]
    AUDIT["sampling_frame_coin_months"]=receipt["eligible"]
    AUDIT.update(symbol=sym,month=str(m)[:7],percentile_clock="linear empirical percentile of preceding fills, interval [ts - 30 days, ts] with lower fill ID at equal ts")
    if select_only:return dict(selection_only=True)
    with tempfile.TemporaryDirectory() as tmp,duckdb.connect() as con:
        temp=Path(tmp)
        con.execute("set memory_limit='4GB'")
        con.execute("set threads=2")
        con.execute("set temp_directory=?",[str(temp/"spill")])
        files={}
        for layer in ("L1","L3"):
            files.update(materialize(assets[layer],m,temp))
        expected={f:hashlib.sha256() for f in set(files)|{"messages_only"}}
        actual={f:hashlib.sha256() for f in expected}
        counts=defaultdict(lambda:[0,0]);discrepancies=[]
        first,cum,prevclose=initial_observations(con,temp,sym,m)
        AUDIT.update(first_kline=str(first),initial_cumulative_delta=cum)
        d=max(first,m-30*DAY)
        avail={}
        for kind in ("trades","aggTrades"):
            prefix=f"data/futures/um/daily/{kind}/{sym}/"
            avail[kind]={date.fromisoformat(k[-14:-4]) for k in common.keys(prefix)}
        gap_dates=set()
        from native_clock import RollingPercentile
        clock=RollingPercentile(temp)
        while d<=month_end(m):
            emit=d>=m
            if d not in avail["trades"] or d not in avail["aggTrades"]:
                if emit:raise ValueError(f"source archive missing in selected calendar month {d}")
                gap_dates.add(d);d+=DAY
                continue
            frames,cum,prevclose=rebuild(con,temp,sym,d,first,cum,prevclose,emit,clock)
            if emit:
                path=csv_archive(temp,sym,"metrics",str(d))
                if path is None:raise ValueError(f"metrics absent {d}")
                common.guard(d)
                metrics=pd.read_csv(path)
                metrics["ts"]=(pd.to_datetime(metrics.pop("create_time"),utc=True)-pd.Timestamp("1970-01-01",tz="UTC"))//pd.Timedelta(milliseconds=1)
                common.guard(int(metrics.ts.max()))
                frames["data"]=metrics
                for freq,oracle in frames.items():
                    common.guard(month_end(m))
                    if freq in files:
                        published=con.execute("select * from read_parquet(?) where ts>=? and ts<?",[str(files[freq]),utc_ms(d),utc_ms(d+DAY)]).df()
                    elif freq=="messages_only":
                        published=oracle.iloc[:0].copy()
                    else:raise ValueError("missing required file "+freq)
                    if freq!="data" and "history_gap" in published:
                        oracle["history_gap"]=int(any(d-30*DAY<=gap<d for gap in gap_dates))
                    elif freq!="data" and freq in files:
                        AUDIT.setdefault("optional_fields_absent",{})[freq]=["history_gap"]
                    counts[freq][0]+=len(oracle); counts[freq][1]+=len(published)
                    if set(oracle.columns)!=set(published.columns):raise ValueError("schema differs "+freq)
                    a=hashlib.sha256();b=hashlib.sha256()
                    hash_rows(oracle,a);hash_rows(published,b)
                    expected[freq].update(a.digest());actual[freq].update(b.digest())
                    if a.digest()!=b.digest():
                        mismatched=[];errors={}
                        for col in oracle.columns:
                            l=hashlib.sha256();r=hashlib.sha256()
                            hash_rows(oracle[sorted({"ts",col})],l)
                            hash_rows(published[sorted({"ts",col})],r)
                            if l.digest()!=r.digest():
                                mismatched.append(col)
                                if col!="ts" and pd.api.types.is_numeric_dtype(oracle[col]) and oracle.ts.is_unique and published.ts.is_unique:
                                    diff=(oracle.set_index("ts")[col]-published.set_index("ts")[col]).abs().dropna()
                                    if not diff.empty and np.isfinite(diff.max()):errors[col]=float(diff.max())
                        discrepancies.append(dict(date=str(d),frequency=freq,columns=mismatched,max_abs_errors=errors,independent_rows=len(oracle),published_rows=len(published),missing_ts=len(set(oracle.ts)-set(published.ts)),unexpected_ts=len(set(published.ts)-set(oracle.ts))))
                AUDIT["last_date_checked"]=str(d)
            d+=DAY
        clock.close()
        evidence={f:dict(independent_rows=n[0],published_rows=n[1],
                        independent_sha256=expected[f].hexdigest(),published_sha256=actual[f].hexdigest()) for f,n in counts.items()}
        return dict(hash_method="SHA256 over ordered daily SHA256 digests of canonical sorted-column CSV rows, numeric values printed to 9 decimal places",evidence=evidence,mismatching_days=discrepancies,**{"pass":not discrepancies and all(a==b for a,b in counts.values())})
