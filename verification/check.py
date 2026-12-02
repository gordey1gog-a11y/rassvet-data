"""Independent sealed-data audit. All market data stays on a GitHub runner."""
import argparse
import calendar
import csv
import hashlib
import io
import json
import math
import os
import re
import shutil
import subprocess
import sys
import tempfile
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import urlparse

import duckdb
import numpy as np
import pandas as pd
import requests

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import common

REPO = "gordey1gog-a11y/rassvet-data"
PATTERN = re.compile(r"^(\w+USDT)_(L[13])_(\d{4}-\d\d-\d\d)_(\d{4}-\d\d-\d\d)_(\d+)_(\d+)_(\d{4}(?:\d{2})?)_(data|1s|5s|15s|30s|1m|messages_only)\.parquet$")
SEED = b"RASSVET Night DATA 20261202 A16 independent verification"
DAY = timedelta(days=1)
AUDIT = {}


def month_end(d):
    return d.replace(day=calendar.monthrange(d.year, d.month)[1])


def utc_ms(d):
    return int(datetime.combine(d, datetime.min.time(), timezone.utc).timestamp()*1000)


def sampled(keys, count, label):
    def score(key):
        return hashlib.sha256(SEED + label.encode() + str(key).encode()).hexdigest()
    return sorted(keys, key=score)[:count]


def api(path):
    return json.loads(subprocess.check_output(["gh","api",path], text=True))


def metadata(symbol):
    release = api(f"repos/{REPO}/releases/tags/data-v1-{symbol}")
    by_name = {}
    page = 1
    while True:
        batch = api(f"repos/{REPO}/releases/{release['id']}/assets?per_page=100&page={page}")
        by_name.update({x["name"]:x for x in batch})
        if len(batch)<100:
            break
        page+=1
    return by_name


def inventory(symbol,minute_only=False):
    all_assets = metadata(symbol)
    units = defaultdict(dict)
    counts=defaultdict(int)
    for name in all_assets:
        m=PATTERN.fullmatch(name)
        if m and m[2]=="L1":
            counts["_".join(m.groups()[:6])]+=1
    for name, asset in all_assets.items():
        match = PATTERN.fullmatch(name)
        if not match:
            continue
        sym, layer, begin, end, run, attempt, period, freq = match.groups()
        if sym!=symbol:
            continue
        if layer=="L3" and len(period)!=6:
            continue
        ident="_".join((sym,layer,begin,end,run,attempt))
        if layer=="L1" and counts[ident]==1:
            first=date.fromisoformat(begin).replace(day=1)
            months=[]
            while str(first)<=end:
                months.append(first);first=month_end(first)+DAY
        elif len(period)==6:
            months=[datetime.strptime(period,"%Y%m").date()]
        else:
            months=[date(int(period),i,1) for i in range(1,13)]
        ident="_".join((sym,layer,begin,end,run,attempt))
        manifest=all_assets.get("manifest_"+ident+".csv")
        if manifest:
            manifest=dict(manifest,gap_asset=all_assets.get("gaps_"+ident+".csv"))
        elif layer=="L3" and re.fullmatch(r"sha256:[0-9a-f]{64}",asset.get("digest") or ""):
            manifest={"name":"manifest_"+ident+".csv","month_only":True}
        else:
            continue
        for start in months:
            if month_end(start)>common.SEAL or begin>str(start) or end<str(month_end(start)):
                continue
            units[(start,layer,begin,end,int(run),int(attempt))][freq]=(asset,manifest)
    selected = defaultdict(dict)
    for (start,layer,begin,end,run,attempt), freqs in sorted(units.items()):
        required = {"data"} if layer=="L1" else ({"1s"} if minute_only else {"1s","5s","15s","30s","1m"})
        if required.issubset(freqs):
            previous=selected[start].get(layer)
            # Favor a manifested cohort; never mix frequencies from separate attempts.
            if previous and next(iter(freqs.values()))[1].get("month_only") and not next(iter(previous.values()))[1].get("month_only"):
                continue
            selected[start][layer]=freqs
    return selected


def checked_get(asset, dest, day, expected_sha=None):
    common.guard(day)
    url = asset["browser_download_url"]
    if not url.startswith("https://github.com/"+REPO+"/releases/download/data-v1-"):
        raise ValueError("unexpected asset origin")
    with requests.get(url, stream=True, timeout=(15,120)) as response:
        response.raise_for_status()
        sha=hashlib.sha256()
        with dest.open("wb") as target:
            for chunk in response.iter_content(2**20):
                target.write(chunk); sha.update(chunk)
    digest=sha.hexdigest()
    if expected_sha and digest!=expected_sha:
        raise ValueError("asset checksum differs")
    api_sha=asset.get("digest")
    if api_sha and api_sha!="sha256:"+digest:
        raise ValueError("GitHub release checksum differs")
    return digest


def archive_days_present(freqs, d, temp, cache):
    # A year-level L1 file can contain a partial first or last month.
    _,manifest=next(iter(freqs.values()))
    if manifest.get("month_only"):
        # A complete dense minute index proves daily presence for THIS month.
        # Full semantic agreement still requires the separate raw-archive check.
        path=materialize(freqs,d,temp,{"1m"})["1m"]
        try:
            common.guard(month_end(d))
            with duckdb.connect() as con:
                rows,distinct,aligned,lo,hi=con.execute(
                    "select count(*),count(distinct ts),count(*) filter(where ts%60000=0),min(ts),max(ts) from read_parquet(?)",
                    [str(path)]).fetchone()
            if hi is None:return False
            common.guard(hi)
            count=month_end(d).day*1440
            return rows==distinct==aligned==count and lo==utc_ms(d) and hi==utc_ms(month_end(d)+DAY)-60000
        finally:
            path.unlink()
    item=manifest.get("gap_asset")
    if item is None:return False
    name=item["name"]
    if name not in cache:
        path=temp/name
        checked_get(item,path,month_end(d))
        with path.open(newline="") as src:
            cache[name]={row["date"] for row in csv.DictReader(src) if row["status"]=="PRESENT" and int(row["rows"])>0}
    return all(str(d+i*DAY) in cache[name] for i in range(month_end(d).day))


def materialize(freqs, d, temp, only=None):
    files={}
    manifests={}
    for freq,(asset,manifest) in freqs.items():
        if only and freq not in only:
            continue
        if manifest.get("month_only"):
            digest=asset.get("digest") or ""
            if not re.fullmatch(r"sha256:[0-9a-f]{64}",digest):
                raise ValueError("unmanifested asset lacks a GitHub SHA-256")
            path=temp/asset["name"]
            checked_get(asset,path,month_end(d),digest[7:])
            AUDIT.setdefault("month_only_evidence",{})[asset["name"]]={
                "url":asset["browser_download_url"],"github_sha256":digest[7:],
                "month":str(d)[:7],"unit_manifest":"MISSING","unit_coverage":"UNVERIFIED"}
            files[freq]=path
            continue
        if manifest['name'] not in manifests:
            path=temp/manifest['name']
            checked_get(manifest,path,month_end(d))
            common.guard(month_end(d))
            with path.open(newline="") as src:
                row=next(csv.DictReader(src))
            common.guard(int(row['last_ts']))
            manifests[manifest['name']]=dict(zip(json.loads(row['asset_urls']),json.loads(row['sha256']),strict=True))
        sha=manifests[manifest['name']][asset['browser_download_url']]
        path=temp/asset['name']
        checked_get(asset,path,month_end(d),sha)
        files[freq]=path
    return files


def csv_archive(temp,symbol,kind,period,interval=""):
    cadence="daily" if len(period)==10 else "monthly"
    folder = "/".join(x for x in [kind,symbol,interval] if x)
    fname=f"{symbol}-{interval or kind}-{period}.zip"
    key=f"data/futures/um/{cadence}/{folder}/{fname}"
    path=temp/("source_"+kind+".zip")
    if not common.archive(key,path):
        return None
    common.guard(key)
    import zipfile
    dest=path.with_suffix(".csv")
    with zipfile.ZipFile(path) as z, z.open(z.namelist()[0]) as src, dest.open("wb") as target:
        shutil.copyfileobj(src,target)
    path.unlink()
    return dest


def frame(con,src,names,dt,table):
    common.guard(dt)
    with src.open("rb") as f:
        header=not f.readline().split(b",")[0].isdigit()
    columns=",".join(f"'{k}':'{v}'" for k,v in names.items())
    con.execute(f"create or replace temp table {table} as select * from read_csv(?,header={str(header).lower()},columns={{{columns}}})",[str(src)])


KLINE=dict(zip(["ts","open","high","low","close","volume","end_ts","quote","count","buy_qty","buy_quote","ignore"],
               ["BIGINT"]+["DOUBLE"]*5+["BIGINT","DOUBLE","BIGINT","DOUBLE","DOUBLE","DOUBLE"]))
AGG={"id":"BIGINT","price":"DOUBLE","qty":"DOUBLE","first_id":"BIGINT","last_id":"BIGINT","ts":"BIGINT","maker":"BOOLEAN"}
TRADES={"id":"BIGINT","price":"DOUBLE","qty":"DOUBLE","quote":"DOUBLE","ts":"BIGINT","maker":"BOOLEAN"}


def freeze(name,symbol,builder):
    # Reuse the exact sample and exact release asset IDs after a retry.
    assets=metadata(symbol)
    if name in assets:
        with tempfile.TemporaryDirectory() as t:
            path=Path(t)/name
            checked_get(assets[name],path,common.SEAL)
            return json.loads(path.read_text())
    payload=builder()
    with tempfile.TemporaryDirectory() as t:
        path=Path(t)/name
        path.write_text(json.dumps(payload),encoding="utf-8")
        common.publish("data-v1-"+symbol,path)
    return payload


def minute_check(symbol):
    from source_minute import complete_months, build_seconds
    def choose():
        # Read only archive names and release metadata before freezing the sample.
        available=complete_months(symbol)
        old_name="audit_sample_20261202_minute_"+symbol+".json"
        old=metadata(symbol).get(old_name)
        if old:
            with tempfile.TemporaryDirectory() as t:
                path=Path(t)/"sample.json"
                checked_get(old,path,common.SEAL)
                previous=json.loads(path.read_text(encoding="utf-8"))
            months=[date.fromisoformat(k) for k in previous["months"]]
            if len(set(months))!=3 or not set(months)<=set(available):
                raise ValueError("previously frozen three-month sample lacks complete source coverage")
            snapshots=previous["months"]
            sampling="preserved earlier frozen sample"
        else:
            months=sampled(available,3,"minute-"+symbol)
            inv=inventory(symbol,minute_only=True)
            snapshots={str(d):inv.get(d,{}).get("L3",{}).get("1s") for d in months}
            sampling="seeded hash sample without replacement from complete source months"
        if len(months)!=3:raise ValueError(f"only {len(months)} of three full months available")
        return {"eligible":len(available),"eligible_months":[str(m)[:7] for m in available],
                "selection":sampling,"months":snapshots}
    receipt=freeze("audit_sample_20261202_source_minute_"+symbol+".json",symbol,choose)
    months={date.fromisoformat(k):v for k,v in receipt["months"].items()}
    AUDIT.update(symbol=symbol,sampling_frame_months=receipt["eligible"],
        sampling_rule=receipt["selection"],months=[str(m)[:7] for m in months],months_finished=[],
        production_commit=os.environ.get("GITHUB_SHA"),whole_L3_coverage="not evaluated by this minute check")
    for m,snapshot in months.items():
        scope="PUBLISHED_PARQUET" if snapshot else "RECONSTRUCTED_ONLY"
        AUDIT["current_month_scope"]=scope
        record={"month":str(m)[:7],"scope":scope,"expected_minutes":month_end(m).day*1440}
        try:
            with tempfile.TemporaryDirectory() as tmp, duckdb.connect() as con:
                temp=Path(tmp)
                con.execute("set threads=2");con.execute("set memory_limit='4GB'")
                con.execute("set temp_directory=?",[str(temp/"spill")])
                if snapshot:
                    path=materialize({"1s":snapshot},m,temp,{"1s"})["1s"]
                    common.guard(month_end(m))
                    con.execute("create temp table bars as select * from read_parquet(?)",[str(path)])
                    record.update(published_asset=snapshot[0]["browser_download_url"],unresolved_dates=[],duplicate_dates=[])
                else:record.update(build_seconds(con,temp,symbol,m,AUDIT))
                low,high=con.execute("select min(ts),max(ts) from bars").fetchone()
                if high is not None:
                    common.guard(high)
                    if low<utc_ms(m) or high>=utc_ms(month_end(m)+DAY):raise ValueError("unexpected 1s timestamps")
                ref=csv_archive(temp,symbol,"klines",str(m)[:7],"1m")
                if ref is None:raise ValueError("official monthly klines missing")
                frame(con,ref,KLINE,month_end(m),"official")
                count,unique,aligned,lo,hi=con.execute("select count(*),count(distinct ts),count(*) filter(where ts%60000=0),min(ts),max(end_ts) from official").fetchone()
                if hi is None:raise ValueError("empty official month")
                common.guard(hi)
                if count!=unique or count!=aligned or count!=record["expected_minutes"] or lo!=utc_ms(m) or hi!=utc_ms(month_end(m)+DAY)-1:
                    raise ValueError("official monthly 1m reference has a duplicate, gap or invalid grid")
                dates=[m+i*DAY for i in range(month_end(m).day) if str(m+i*DAY) not in record["unresolved_dates"]]
                if record["duplicate_dates"]:
                    control=score_days(con,"control_bars",[date.fromisoformat(d) for d in record["duplicate_dates"]])
                    record["raw_once_control"]=dict(minutes=control[0],mismatches=control[1],
                        mismatch_pct=100*control[1]/control[0],scope="each source row once, duplicate IDs retained; affected days only")
                n,b,empty=score_days(con,"bars",dates)
                record.update(minutes=n,mismatches=b,no_trade_minutes=empty)
                if n!=len(dates)*1440:raise ValueError("comparison denominator differs from scored calendar days")
        except Exception as exc:
            record.update(minutes=0,mismatches=0,reason=f"{type(exc).__name__}: {exc}")
        record.update(score_summary([record]))
        AUDIT["months_finished"].append(record)
    scopes={r["scope"] for r in AUDIT["months_finished"]}
    summary=score_summary(AUDIT["months_finished"])
    for_scope={k:score_summary([r for r in AUDIT["months_finished"] if r["scope"]==k]) for k in sorted(scopes)}
    for group in for_scope.values():group["months"]=group["month_count"]
    return dict(**summary,by_scope=for_scope,
        published_three_month_parity=scopes=={"PUBLISHED_PARQUET"} and summary["pass"])


def score_summary(records):
    expected=sum(r["expected_minutes"] for r in records)
    scored=sum(r["minutes"] for r in records)
    bad=sum(r["mismatches"] for r in records)
    unresolved=expected-scored
    if unresolved<0:raise ValueError("negative unresolved minutes")
    integrity=any(r.get("duplicate_dates") or r.get("unresolved_dates") or r.get("reason") for r in records)
    pct=100*bad/scored if scored else None
    return dict(month_count=len(records),expected_minutes=expected,minutes=scored,mismatches=bad,
        unresolved_minutes=unresolved,mismatch_pct=pct,scored_threshold_pass=pct is not None and pct<0.1,
        mismatch_pct_lower_bound=100*bad/expected,mismatch_pct_upper_bound=100*(bad+unresolved)/expected,
        integrity_pass=not integrity,**{"pass":not unresolved and not integrity and pct is not None and pct<0.1})


def score_days(con,bar_table,days):
    if not days:return (0,0,0)
    if bar_table not in {"bars","control_bars"}:raise ValueError("unexpected bar table")
    con.execute("create or replace temp table selected_day(day_start bigint)")
    con.executemany("insert into selected_day values (?)",[(utc_ms(d),) for d in days])
    con.execute(f"create or replace temp view selected_bars as select * from {bar_table} where ts//86400000*86400000 in(select day_start from selected_day)")
    con.execute("create or replace temp view selected_reference as select * from official where ts//86400000*86400000 in(select day_start from selected_day)")
    return con.execute("""with reconstructed as (
              select ts//60000*60000 ts,first(open order by ts) o,max(high) h,min(low) l,
                last(close order by ts) c,sum(volume) v,count(*) n,count(distinct ts) un from selected_bars group by 1
              ),joined as (
                select coalesce(a.ts,b.ts) ts,a.*,b.o,b.h,b.l,b.c,b.v,b.n,b.un
                from selected_reference a full join reconstructed b using(ts)
              ),carry as (
                select *,last_value(c ignore nulls) over(order by ts) last_close from joined
              )
              select count(*),sum(case when open is null or (n is null and volume!=0)
               or (n is not null and n!=un) or coalesce(o,last_close) is null
               or abs(coalesce(o,last_close)-open)>1e-9 or abs(coalesce(h,last_close)-high)>1e-9
               or abs(coalesce(l,last_close)-low)>1e-9 or abs(coalesce(c,last_close)-close)>1e-9
               or abs(coalesce(v,0)-volume)>1e-9 then 1 else 0 end),
               sum(case when n is null then 1 else 0 end) from carry""").fetchone()


def cli(argv=None):
    if os.environ.get("GITHUB_ACTIONS")!="true":
        raise RuntimeError("market-data verification must run on a GitHub runner")
    parser=argparse.ArgumentParser()
    parser.add_argument("mode",choices=["independent","select","minute"])
    parser.add_argument("symbol",nargs="?")
    args=parser.parse_args(argv)
    symbol=args.symbol or "BTCUSDT"
    tag="data-v1-"+symbol
    AUDIT.update(mode=args.mode,repository=REPO,run_id=os.environ.get("GITHUB_RUN_ID"),seal=str(common.SEAL))
    try:
        if args.mode=="minute":
            if symbol not in {"BTCUSDT","ETHUSDT"}:raise ValueError("unexpected official-kline test symbol")
            AUDIT.update(minute_check(symbol))
        else:
            import oracle
            repo_root=Path(__file__).resolve().parents[1]
            roles=repo_root/"COIN_ROLES.json"
            if roles.exists():
                symbols=list(json.loads(roles.read_text(encoding="utf-8-sig")))
            else:
                role_meta=metadata("BTCUSDT")["COIN_ROLES.json"]
                with tempfile.TemporaryDirectory() as t:
                    rp=Path(t)/"roles.json"
                    checked_get(role_meta,rp,common.SEAL)
                    symbols=list(json.loads(rp.read_text(encoding="utf-8-sig")))
            if len(symbols)!=30:raise ValueError("sampling frame has fewer or more than 30 symbols")
            AUDIT.update(oracle.run(symbols,args.mode=="select"))
        AUDIT["status"]="INCOMPLETE" if AUDIT.get("unresolved_minutes",0)>0 else "AGREE" if AUDIT.get("pass") else ("DISAGREE" if AUDIT.get("pass") is False else "SELECTED")
    except Exception as exc:
        AUDIT.update(status="INCOMPLETE",reason=f"{type(exc).__name__}: {exc}")
        import traceback
        traceback.print_exc()
    AUDIT["guard_blocked"]=common.BLOCKED
    fname="check_"+args.mode+"_"+symbol+"_"+os.environ["GITHUB_RUN_ID"]+"_"+os.environ.get("GITHUB_RUN_ATTEMPT","1")+".json"
    out=Path(fname)
    out.write_text(json.dumps(AUDIT,indent=2,allow_nan=False),encoding="utf-8")
    common.publish(tag,out)
    print(tag+"/"+fname, AUDIT["status"])
    return 0 if AUDIT["status"] in {"AGREE","SELECTED"} else 1


if __name__=="__main__":
    sys.modules["check"]=sys.modules[__name__]
    sys.exit(cli())