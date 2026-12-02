from common import *
import json,re,tempfile
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

def digest(path):
    with path.open('rb') as f:return hashlib.file_digest(f,'sha256').hexdigest()
def data_get(url,h,dest,end):
    guard(end)
    with requests.get(url,stream=True,timeout=120) as r:
        r.raise_for_status()
        with dest.open('wb') as f:
            for chunk in r.iter_content(2**20):f.write(chunk)
    if digest(dest)!=h:raise ValueError('published input digest')
def add_rows(h,batch):
    data=pd.util.hash_pandas_object(batch.to_pandas(),index=False,categorize=False).to_numpy(dtype='<u8')
    h.update(data.tobytes())
def group_repack(s,l,b,e,frequency,entries,sizes):
    if len(entries)<2 or sum(sizes.get(url,2_000_000_000) for url,h in entries)>1_900_000_000:return entries
    cutoff=date.fromisoformat(e);guard(cutoff)
    with tempfile.TemporaryDirectory() as td:
        folder=Path(td);files=[];schemas=[]
        for i,(url,h) in enumerate(sorted(entries)):
            path=folder/f'{i:03}.parquet';data_get(url,h,path,cutoff);guard(cutoff)
            files.append(path);schemas.append(pq.read_schema(path))
        schema=pa.unify_schemas(schemas,promote_options='permissive')
        out=folder/f'{s}_{l}_{b}_{e}_{os.environ["GITHUB_RUN_ID"]}_{os.environ.get("GITHUB_RUN_ATTEMPT","1")}_annual_{frequency}.parquet'
        src_hash=hashlib.sha256();cnt=0;last=None
        with pq.ParquetWriter(out,schema,compression='zstd') as w:
            for path in files:
                guard(cutoff)
                for batch in pq.ParquetFile(path).iter_batches(batch_size=65536):
                    batch=batch.cast(schema);ts=batch.column('ts')
                    if len(ts):
                        lo=ts[0].as_py();hi=ts[-1].as_py();guard(int(hi))
                        if last is not None and lo<last:raise ValueError('period order')
                        last=hi
                    add_rows(src_hash,batch);w.write_batch(batch);cnt+=len(batch)
        if out.stat().st_size>1_900_000_000:return entries
        out_hash=hashlib.sha256();observed=0;guard(cutoff)
        for batch in pq.ParquetFile(out).iter_batches(batch_size=65536):
            add_rows(out_hash,batch);observed+=len(batch)
        if observed!=cnt or out_hash.digest()!=src_hash.digest():raise ValueError('row digest differs after packing')
        sha=digest(out);tag='data-v1-'+s
        publish(tag,f'{out}#rows={cnt} sha256={sha}')
        return [(f"https://github.com/{os.environ['GITHUB_REPOSITORY']}/releases/download/{tag}/{out.name}",sha)]
def main():
    s=os.environ['UNIT'].split(':')[1];plan=json.loads(Path('pack_plan'+os.environ['UNIT'].split(':')[0][4:]+'.json').read_text(encoding='utf-8-sig'))[s]
    tag='data-v1-'+s
    release=json.loads(subprocess.check_output(['gh','api',f"repos/{os.environ['GITHUB_REPOSITORY']}/releases/tags/{tag}"]))
    sizes={a['browser_download_url']:a['size'] for a in release['assets']}
    results=[]
    for unit,row in plan.items():
        _,l,b,e=unit.split(':')
        if isinstance(row,str):
            original=row
            guard(date.fromisoformat(e))
            asset=next(a for a in release['assets'] if a['name']==original)
            resp=requests.get(asset['browser_download_url'],timeout=60);resp.raise_for_status()
            if asset['digest']!='sha256:'+hashlib.sha256(resp.content).hexdigest():raise ValueError('input receipt hash')
            row=next(csv.DictReader(io.StringIO(resp.text)))
            row['original_receipt']=original
        old=list(zip(json.loads(row['asset_urls']),json.loads(row['sha256'])))
        groups={}
        for url,h in old:
            freq='messages_only' if url.endswith('_messages_only.parquet') else url.rsplit('_',1)[-1][:-8]
            groups.setdefault(freq,[]).append((url,h))
        new=[]
        for freq,entries in groups.items():new.extend(group_repack(s,l,b,e,freq,entries,sizes))
        if new!=old:
            results.append({'unit':unit,'original_receipt':row['original_receipt'],'asset_urls':json.dumps([r[0] for r in new]),'sha256':json.dumps([r[1] for r in new]),'rows':row['rows']})
    path=Path(f'pack_{s}_{os.environ["GITHUB_RUN_ID"]}_{os.environ.get("GITHUB_RUN_ATTEMPT","1")}.json')
    path.write_text(json.dumps(results));publish(tag,path)
