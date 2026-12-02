"""Verification-only OHLCV rebuild. This module cannot publish market data."""
import ast
import calendar
import hashlib
import re
from collections import Counter
from datetime import date,timedelta
from pathlib import Path

import common


def complete_months(symbol):
    daykeys=common.keys(f"data/futures/um/daily/trades/{symbol}/")
    days={date.fromisoformat(k[-14:-4]) for k in daykeys}
    if not days:return []
    months={date.fromisoformat(k[-11:-4]+"-01") for k in common.keys(f"data/futures/um/monthly/klines/{symbol}/1m/")}
    counts=Counter(d.replace(day=1) for d in days)
    # First observed day can be an IPO stub; accept it only with an earlier observed day.
    return sorted(m for m in months if m>min(days) and counts[m]==calendar.monthrange(m.year,m.month)[1])


def production_projection():
    flow=Path(__file__).resolve().parents[1]/"flow.py"
    tree=ast.parse(flow.read_text(encoding="utf-8-sig"))
    result=[]
    for node in ast.walk(tree):
        if not isinstance(node,ast.Constant) or not isinstance(node.value,str):continue
        sql=node.value
        match=re.search(r"^\s*select\s+(ts\s*//\s*1000\s*\*\s*1000\s+as\s+bar,.*?\bsum\(qty\)\s+volume)\s*,",sql,re.I|re.S)
        if not match:continue
        if not re.search(r"from\s+fills\s+join\s+labels\s+using\(id\)\s+group\s+by\s+1\s+order\s+by\s+1",sql,re.I):
            raise ValueError("production source/grouping contract changed")
        result.append(match[1])
    if len(result)!=1:raise ValueError("ambiguous or missing production OHLCV projection")
    cols=result[0]
    compact="".join(cols.lower().split())
    expected="ts//1000*1000asbar,first(priceorderbyts,id)aspx_open,max(price)aspx_high,min(price)aspx_low,last(priceorderbyts,id)aspx_close,sum(qty)volume"
    if compact!=expected:raise ValueError("production OHLCV expressions changed")
    return cols


def build_seconds(con,temp,symbol,m,audit):
    from check import TRADES, csv_archive, frame, month_end, utc_ms
    sql=production_projection()
    audit["production_ohlcv_sql_sha256"]=hashlib.sha256(sql.encode()).hexdigest()
    audit["production_ohlcv_source"]="flow.py, fills grouped by UTC second"
    con.execute("create temp table bars(ts bigint,open double,high double,low double,close double,volume double)")
    con.execute("create temp table control_bars as select * from bars where false")
    d=m;fill_count=0;daily=[];unresolved=[];duplicate_days=[];verified_files=0
    while d<=month_end(m):
        info={"date":str(d)}
        try:
            path=csv_archive(temp,symbol,"trades",str(d))
            if path is None:raise ValueError("official raw archive missing")
            verified_files+=1
            frame(con,path,TRADES,d,"fills")
            path.unlink()
            common.guard(d)
            start=utc_ms(d);end=utc_ms(d+timedelta(days=1))
            n,ids,lo,hi,outside,null_id,null_ts=con.execute("""select count(*),count(distinct id),min(ts),max(ts),
                count(*) filter(where ts<? or ts>=?),count(*) filter(where id is null),
                count(*) filter(where ts is null) from fills""",[start,end]).fetchone()
            if hi is not None:common.guard(int(hi))
            info.update(fills=n,distinct_ids=ids,min_ms=lo,max_ms=hi,out_of_day_rows=outside,
                        null_ids=null_id,null_timestamps=null_ts)
            if n>ids+null_id:
                dup=con.execute("""with dup as (select id,count(*) n,
                    count(distinct (ts,price,qty,quote,maker)) variants
                    from fills where id is not null group by id having count(*)>1)
                    select count(*),sum(n-1),count(*) filter(where variants=1),
                    count(*) filter(where variants>1),sum(n-variants),sum(n*n-n) from dup""").fetchone()
                info.update(zip(("duplicate_id_count","extra_id_occurrences","identical_only_id_count",
                    "conflicting_id_count","extra_identical_rows","extra_production_join_rows"),map(int,dup)))
            if not n or outside or null_id or null_ts:
                raise ValueError("production rejects out-of-day timestamps or input lacks required timestamps/IDs")
            con.execute("begin transaction")
            try:
                if n!=ids:
                    # Production labels have exactly one row per source row. Its inner
                    # join on ID multiplies n occurrences of the same ID into n*n rows.
                    con.execute(f"insert into control_bars select {sql} from fills group by 1 order by 1")
                    con.execute(f"insert into bars select {sql} from fills join (select id from fills) labels using(id) group by 1 order by 1")
                else:
                    con.execute(f"insert into bars select {sql} from fills group by 1 order by 1")
                con.execute("commit")
            except Exception:
                con.execute("rollback")
                raise
            if n!=ids:
                duplicate_days.append(str(d));info["status"]="SCORED_PRODUCTION_JOIN_INTEGRITY_FAIL"
            else:info["status"]="SCORED"
            fill_count+=n
        except Exception as exc:
            unresolved.append(str(d));info.update(status="UNVERIFIED",reason=f"{type(exc).__name__}: {exc}")
        daily.append(info);d+=timedelta(days=1)
    con.execute("drop table if exists fills")
    return {"fills_scored":fill_count,"days":daily,"source_archive_sha256_verified_days":verified_files,
            "unresolved_dates":unresolved,"duplicate_dates":duplicate_days}
