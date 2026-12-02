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
    d=m;fill_count=0;daily=[]
    while d<=month_end(m):
        path=csv_archive(temp,symbol,"trades",str(d))
        if path is None:raise ValueError(f"official fills archive missing for frozen day {d}")
        frame(con,path,TRADES,d,"fills")
        path.unlink()
        common.guard(d)
        n,lo,hi,ids=con.execute("select count(*),min(ts),max(ts),count(distinct id) from fills").fetchone()
        if not n:raise ValueError(f"empty fills archive for frozen day {d}")
        common.guard(int(hi))
        if lo<utc_ms(d) or hi>=utc_ms(d+timedelta(days=1)) or n!=ids:raise ValueError(f"fill timestamp or ID integrity check failed for {d}")
        # Production derives one large-trade label for each unique fill ID. None
        # of its six OHLCV fields depend on that label; that join is a bijection.
        con.execute(f"insert into bars select {sql} from fills group by 1 order by 1")
        fill_count+=n;daily.append({"date":str(d),"fills":n})
        d+=timedelta(days=1)
    con.execute("drop table fills")
    return {"fills":fill_count,"days":daily,"source_archive_sha256_verified_days":len(daily)}
