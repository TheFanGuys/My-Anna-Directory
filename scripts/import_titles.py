"""Recover exactly the validated titles-only CSV shards from the source snapshot."""
from pathlib import Path
import concurrent.futures, csv, gzip, hashlib, json, os, shutil, tempfile, time, urllib.request
import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "data"
EXPECTED = json.loads((DATA/"source-manifest.json").read_text())
HF="https://huggingface.co/datasets/P1ayer-1/annas-archive-index"
API="https://datasets-server.huggingface.co/parquet?dataset=P1ayer-1%2Fannas-archive-index"

def digest(path):
    with gzip.open(path,"rb") as f: return hashlib.file_digest(f,"sha256").hexdigest()

def download(url, fname, expected_size):
    for attempt in range(3):
        try:
            with urllib.request.urlopen(url,timeout=120) as resp, fname.open("wb") as out:
                shutil.copyfileobj(resp,out,1024*1024)
            if fname.stat().st_size != expected_size:
                raise IOError("Parquet byte count differs from manifest")
            return
        except Exception:
            if attempt==2: raise
            time.sleep(3*(attempt+1))

def process(job):
    expected, asset=job
    out = DATA/expected["file"]
    if out.exists() and digest(out)==expected["csv_sha256"]:
        print("Verified existing",out.name,flush=True)
        return expected["title_records"]
    with tempfile.TemporaryDirectory() as tmp:
        f=Path(tmp)/asset["filename"]
        download(asset["url"],f,asset["size"])
        parquet=pq.ParquetFile(f)
        stage=out.with_suffix(".tmp")
        count=0
        try:
            with gzip.open(stage,"wt",encoding="utf-8",newline="",compresslevel=5) as stream:
                writer=csv.writer(stream);writer.writerow(["title"])
                for b in parquet.iter_batches(batch_size=50000,columns=["title"]):
                    for t in b.column(0).to_pylist():
                        if t and t.strip():
                            writer.writerow([t]);count+=1
            if count!=expected["title_records"] or digest(stage)!=expected["csv_sha256"]:
                raise ValueError(f"Recovered source CSV does not match verified snapshot: {out.name}")
            stage.replace(out)
        finally:
            stage.unlink(missing_ok=True)
    print("Verified",out.name,count,flush=True)
    return count

if __name__=="__main__":
    with urllib.request.urlopen(API,timeout=120) as resp: assets=json.load(resp)["parquet_files"]
    assets=sorted(assets,key=lambda x:x["filename"])
    manifest=EXPECTED["shards"]
    assert len(assets)==len(manifest)==18
    for expected,asset in zip(manifest,assets):
        assert expected["file"]==asset["filename"]+".titles.csv.gz"
    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
        count=sum(pool.map(process,zip(manifest,assets)))
    assert count==EXPECTED["title_records"]
    print(f"Verified recovery of all {count:,} nonblank title records.",flush=True)
