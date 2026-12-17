"""Build a title-only, static search index, in reproducible compressed shards."""
from pathlib import Path
from contextlib import ExitStack
import argparse, gzip, json, shutil, tempfile
import duckdb

ROOT = Path(__file__).resolve().parents[1]
BUCKETS = 256
BLOCK = 2048
PATTERN = r"[\p{L}\p{N}_]+"

def bucket(word):
    h = 2166136261
    for b in word.encode("utf-8"):
        h = ((h ^ b) * 16777619) & 0xffffffff
    return h % BUCKETS

def gzjson(path, value):
    with gzip.open(path,"wt",encoding="utf-8",compresslevel=5) as f:
        json.dump(value,f,ensure_ascii=False,separators=(",",":"))

def build(data, output, sample=False):
    expected=json.loads((data/"source-manifest.json").read_text())
    files=sorted(str(p) for p in data.glob("*.titles.csv.gz"))
    if not sample: assert len(files)==18
    if not files: raise ValueError("No recovered title data found")
    temp=output.with_name(output.name+".tmp")
    if temp.exists(): shutil.rmtree(temp)
    (temp/"titles").mkdir(parents=True)
    (temp/"words").mkdir()
    with tempfile.TemporaryDirectory() as td:
        con=duckdb.connect(str(Path(td)/"build.duckdb"))
        con.execute("SET memory_limit='3GB'")
        con.execute("SET threads=4")
        con.execute("SET preserve_insertion_order=false")
        con.execute("CREATE TABLE grouped AS SELECT title, count(*) AS occurrences FROM read_csv(?, header=true,columns={'title':'VARCHAR'},strict_mode=true) GROUP BY title", [files])
        unique, records=con.execute("SELECT count(*),sum(occurrences) FROM grouped").fetchone()
        if not sample: assert (unique, records)==(expected["distinct_exact_title_strings"],expected["title_records"]),(unique,records)
        print(f"{records:,} records / {unique:,} distinct title strings verified",flush=True)
        con.execute("CREATE TABLE titles AS SELECT row_number() OVER (ORDER BY lower(title),title)-1 AS id,title,occurrences FROM grouped")
        con.execute("DROP TABLE grouped")
        cursor=con.execute("SELECT title,occurrences FROM titles ORDER BY id")
        chunks=0; rowTotal=0
        while True:
            rows=cursor.fetchmany(BLOCK)
            if not rows: break
            gzjson(temp/"titles"/f"{chunks:04d}.json.gz",rows)
            chunks+=1;rowTotal+=len(rows)
        assert rowTotal==unique
        print(f"Wrote {chunks:,} browsable title blocks",flush=True)
        # Each token appears at most once for a title. Posting lists are naturally sorted.
        cursor=con.execute("SELECT token,id FROM (SELECT DISTINCT unnest(regexp_extract_all(lower(nfc_normalize(title)),?)) AS token,id FROM titles) ORDER BY token,id",[PATTERN])
        terms=0; last=None; ids=[]; first=[True]*BUCKETS
        with ExitStack() as stack:
            out=[stack.enter_context(gzip.open(temp/"words"/f"{i:02x}.json.gz","wt",encoding="utf-8",compresslevel=4)) for i in range(BUCKETS)]
            for f in out:f.write("{")
            def flush():
                nonlocal terms
                if last is None: return
                b=bucket(last);f=out[b]
                if not first[b]: f.write(",")
                first[b]=False
                f.write(json.dumps(last,ensure_ascii=False)+":")
                json.dump(ids,f,separators=(",",":"))
                terms+=1
            while True:
                pairs=cursor.fetchmany(200000)
                if not pairs:break
                for word,i in pairs:
                    if word!=last:flush();last=word;ids=[]
                    ids.append(i)
            flush()
            for f in out:f.write("}")
        con.close()
    print(f"Indexed {terms:,} distinct search tokens",flush=True)
    stats={"title_records":records,"distinct_titles":unique,"source_shards":len(files),"title_block_size":BLOCK,"title_blocks":chunks,"word_buckets":BUCKETS,"search_tokens":terms,"source_snapshot":"2023-08-22","complete_recovered_snapshot":not sample}
    (temp/"catalog.json").write_text(json.dumps(stats,indent=2)+"\n")
    if output.exists(): shutil.rmtree(output)
    temp.replace(output)
    print(json.dumps(stats,indent=2),flush=True)

if __name__=="__main__":
    p=argparse.ArgumentParser()
    p.add_argument("--data",type=Path,default=ROOT/"data")
    p.add_argument("--output",type=Path,default=ROOT/"web-data")
    p.add_argument("--sample",action="store_true")
    a=p.parse_args();build(a.data,a.output,a.sample)
