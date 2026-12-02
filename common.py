import calendar, csv, hashlib, io, os, re, subprocess, time, zipfile
import xml.etree.ElementTree as ET
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
import requests

SEAL = date(2025, 11, 14)
END = 1763164799999
BLOCKED = 0
S3 = 'https://s3-ap-northeast-1.amazonaws.com/data.binance.vision'
BASE = 'https://data.binance.vision/'

def guard(value):
    global BLOCKED
    if isinstance(value, str):
        m = re.search(r'-(\d{4})-(\d\d)(?:-(\d\d))?\.zip(?:\.CHECKSUM)?$', value)
        if not m:
            raise ValueError('undated archive')
        y, mo = map(int, m.groups()[:2])
        value = date(y, mo, int(m[3]) if m[3] else calendar.monthrange(y, mo)[1])
    if isinstance(value, date):
        bad = value > SEAL
    else:
        bad = value > END
    if bad:
        BLOCKED += 1
        raise ValueError('seal')

def keys(prefix, all_pages=True):
    params = {'prefix':prefix, 'list-type':'2'}
    while True:
        r = requests.get(S3, params=params, timeout=60)
        r.raise_for_status()
        root = ET.fromstring(r.content)
        for elem in root.findall('{*}Contents/{*}Key'):
            k = elem.text
            if k.endswith('.zip'):
                period = k[:-4].split('/')[-1]
                m = re.search(r'(\d{4}-\d\d(?:-\d\d)?)$', period)
                if m and m[1] <= ('2025-10' if len(m[1])==7 else SEAL.isoformat()):
                    yield k
        tok = root.findtext('{*}NextContinuationToken')
        if not tok or not all_pages: break
        params['continuation-token'] = tok

def archive(key, dest):
    guard(key)
    for attempt in range(5):
        try:
            guard(key+'.CHECKSUM')
            check=requests.get(BASE+key+'.CHECKSUM',timeout=40)
            if check.status_code==404: return False
            check.raise_for_status()
            sha=hashlib.sha256()
            guard(key)
            with requests.get(BASE+key,stream=True,timeout=90) as r:
                r.raise_for_status()
                with open(dest,'wb') as f:
                    for part in r.iter_content(2**20):
                        sha.update(part)
                        f.write(part)
            if sha.hexdigest()!=check.text.split()[0]: raise ValueError('checksum')
            return True
        except Exception:
            if attempt==4: raise
            time.sleep(2**attempt)

def rows(key,path):
    guard(key)
    with zipfile.ZipFile(path) as z, z.open(z.namelist()[0]) as member:
        yield from csv.reader(io.TextIOWrapper(member))

def publish(tag, path):
    subprocess.run(['gh','release','upload',tag,str(path)],check=True)
