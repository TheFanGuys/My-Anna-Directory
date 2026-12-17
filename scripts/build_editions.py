"""Build file-level metadata aligned to the existing immutable title IDs.
No book files, torrent retrieval information, or inferred download URLs.
"""
from pathlib import Path
from contextlib import ExitStack
import argparse, concurrent.futures, csv, gzip, hashlib, json, re, shutil, tempfile, time, unicodedata, urllib.request, tarfile, xml.etree.ElementTree as ET
import duckdb

ROOT=Path(__file__).resolve().parents[1]
API="https://datasets-server.huggingface.co/parquet?dataset=P1ayer-1%2Fannas-archive-index"
PG="https://www.gutenberg.org/cache/epub/feeds/pg_catalog.csv"
PG_RDF="https://www.gutenberg.org/cache/epub/feeds/rdf-files.tar.bz2"
BLOCK=2048
BUCKETS=256
PATTERN=r"[\p{L}\p{N}_]+"
# Field order is a public interface used by the browser.
FIELDS=["source_id","author","publisher","year","language","format","size_bytes","md5","md5_is_reported","cover_url","edition","pages","series","volume","unavailable","gutenberg_ids"]

def retry(fn):
    for i in range(3):
        try: return fn()
        except Exception:
            if i==2: raise
            time.sleep(3*(i+1))

def download(url,path,size=None):
    def work():
        with urllib.request.urlopen(urllib.request.Request(url,headers={"User-Agent":"MyAnnaDirectory metadata catalog builder/1.0"}),timeout=180) as r, path.open("wb") as f:
            shutil.copyfileobj(r,f,1024*1024)
        if size is not None and path.stat().st_size!=size: raise IOError("Unexpected source size")
    retry(work)

def assets_to(dir):
    assets=retry(lambda:json.load(urllib.request.urlopen(API,timeout=90)))["parquet_files"]
    assets=sorted(assets,key=lambda a:a["filename"])
    assert [a["filename"] for a in assets]==[f"{i:04d}.parquet" for i in range(18)]
    def one(a):
        path=dir/a["filename"]
        download(a["url"],path,a["size"])
        print("Downloaded",path.name,path.stat().st_size,flush=True)
        return path
    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool: return list(pool.map(one,assets))

def gzjson(path,value):
    with gzip.open(path,"wt",encoding="utf-8",compresslevel=6) as f: json.dump(value,f,ensure_ascii=False,separators=(",",":"))

def bucket(word):
    h=2166136261
    for b in word.encode("utf-8"): h=((h^b)*16777619)&0xffffffff
    return h%BUCKETS

def norm(s):
    s=unicodedata.normalize("NFKD",str(s or "")).casefold()
    s="".join(c for c in s if not unicodedata.combining(c))
    return " ".join("".join(c if c.isalnum() else " " for c in s).split())

def authorwords(a): return {t for t in norm(a).split() if t.isalpha() and len(t)>1 and t not in {"and","editor","edited","translator","author","illustrator","unknown","anonymous"}}
def author_match(a,b):
    x,y=authorwords(a),authorwords(b)
    return bool(x and y and ((x==y and any(len(t)>2 for t in x)) or (len(x&y)>=2 and any(len(t)>2 for t in x&y))))
def pg_index(path):
    result={}
    with path.open(encoding="utf-8-sig",newline="") as f:
        for r in csv.DictReader(f):
            if r["Type"]!="Text" or not r["Text#"].isdigit() or not r["Authors"]: continue
            title=norm(r["Title"])
            if title: result.setdefault(title,[]).append((int(r["Text#"]),r["Authors"]))
    return result
def pg_matches(title,author,pg):
    if not author:return []
    return [i for i,a in pg.get(norm(title),[]) if author_match(author,a)][:8]

def pg_files(archive,matched):
    """Use the official RDF format records, not guessed URLs or scraped pages."""
    ns={"pg":"http://www.gutenberg.org/2009/pgterms/","rdf":"http://www.w3.org/1999/02/22-rdf-syntax-ns#","dct":"http://purl.org/dc/terms/"}
    about="{"+ns["rdf"]+"}about"
    out={}
    with tarfile.open(archive,"r|bz2") as tf:
        for member in tf:
            m=re.search(r"(?:^|/)pg(\d+)\.rdf$",member.name)
            if not (member.isfile() and m and int(m.group(1)) in matched):continue
            gid=int(m.group(1))
            f=tf.extractfile(member)
            if f is None:continue
            tree=ET.fromstring(f.read())
            rights=" ".join(x.text or "" for x in tree.findall(".//dct:rights",ns))
            # Explicit source rights statement required for direct file links.
            if "public domain" not in rights.casefold():continue
            formats={}
            for file in tree.findall(".//pg:file",ns):
                url=file.get(about,"")
                if not re.match(r"^https?://(?:www\.)?gutenberg\.org/",url):continue
                url=re.sub(r"^http:","https:",url)
                mimes=[(x.text or "").casefold() for x in file.findall(".//rdf:value",ns)]
                if any("application/epub+zip" in v for v in mimes):
                    k="EPUB"
                elif any("text/html" in v for v in mimes) and not url.endswith(".zip"):
                    k="Read HTML"
                elif any("text/plain" in v for v in mimes) and not url.endswith(".zip"):
                    k="Plain text"
                else:continue
                if k not in formats or ("images" in url and "noimages" not in url):formats[k]=url
            if formats:out[str(gid)]={"rights":rights,"formats":formats}
    return out

def title_csv(web,path):
    meta=json.loads((web/"catalog.json").read_text())
    counts=0; n=0
    with path.open("w",encoding="utf-8",newline="") as f:
        w=csv.writer(f);w.writerow(["title_id","title","expected"])
        for k in range(meta["title_blocks"]):
            block=json.load(gzip.open(web/"titles"/f"{k:04d}.json.gz","rt",encoding="utf-8"))
            assert len(block)==min(meta["title_block_size"],meta["distinct_titles"]-n)
            for t,c in block:
                w.writerow([n,t,c]);n+=1;counts+=c
    assert (n,counts)==(meta["distinct_titles"],meta["title_records"])
    return meta

def write_author_index(con,root):
    root.mkdir()
    cursor=con.execute("SELECT DISTINCT unnest(regexp_extract_all(lower(nfc_normalize(coalesce(author,''))),?)) AS token,title_id FROM records ORDER BY token,title_id",[PATTERN])
    total=0;last=None;ids=[];first=[True]*BUCKETS
    with ExitStack() as stack:
        out=[stack.enter_context(gzip.open(root/f"{i:02x}.json.gz","wt",encoding="utf-8",compresslevel=5)) for i in range(BUCKETS)]
        for f in out:f.write("{")
        def flush():
            nonlocal total
            if last is None:return
            b=bucket(last);f=out[b]
            if not first[b]:f.write(",")
            first[b]=False
            f.write(json.dumps(last,ensure_ascii=False)+":")
            json.dump(ids,f,separators=(",",":"))
            total+=1
        while True:
            rows=cursor.fetchmany(200000)
            if not rows:break
            for word,i in rows:
                if word!=last:flush();last=word;ids=[]
                ids.append(i)
        flush()
        for f in out:f.write("}")
    return total

def write_facets(con,root):
    root.mkdir()
    options={}
    for kind,col in (("language","language"),("format","format"),("year","year")):
        d=root/kind;d.mkdir()
        cursor=con.execute(f"SELECT DISTINCT {col},title_id FROM records WHERE {col} IS NOT NULL AND trim({col})<>'' "+("AND regexp_full_match(year,'[0-9]{4}')" if kind=="year" else "")+f" ORDER BY {col},title_id")
        result=[];last=None;ids=[]
        def flush():
            if last is None:return
            name=f"{len(result):05d}.json.gz"
            gzjson(d/name,ids)
            result.append({"value":last,"count":len(ids),"file":f"facets/{kind}/{name}"})
        while True:
            chunk=cursor.fetchmany(200000)
            if not chunk:break
            for val,i in chunk:
                if val!=last:flush();last=val;ids=[]
                ids.append(i)
        flush()
        options[kind]=sorted(result,key=lambda r:(-r["count"],r["value"]))
    return options

def build(web,output,source_paths,pg_csv,sample=False,pg_rdf=None):
    pg=pg_index(pg_csv);print("Gutenberg title keys",len(pg),flush=True)
    tmp=output.with_name(output.name+".tmp")
    if tmp.exists():shutil.rmtree(tmp)
    (tmp/"blocks").mkdir(parents=True)
    with tempfile.TemporaryDirectory() as td:
        td=Path(td)
        meta=title_csv(web,td/"titles.csv")
        if not sample:assert (meta["title_records"],meta["distinct_titles"],meta["title_blocks"])==(11778243,6300460,3077)
        con=duckdb.connect(str(td/"enrich.duckdb"))
        con.execute("SET memory_limit='4GB'")
        con.execute("SET threads=4")
        con.execute("SET preserve_insertion_order=false")
        con.execute("CREATE TABLE titles AS SELECT * FROM read_csv(?,header=true,columns={'title_id':'BIGINT','title':'VARCHAR','expected':'BIGINT'},nullstr='__NO_NULL_SENTINEL__')",[str(td/"titles.csv")])
        con.execute("""
          CREATE TABLE records AS
          SELECT t.title_id, p.zlibrary_id AS source_id,
            nullif(trim(p.author),'') AS author, nullif(trim(p.publisher),'') AS publisher,
            nullif(trim(p.year),'') AS year, nullif(lower(trim(p.language)),'') AS language,
            nullif(lower(trim(p.extension)),'') AS format,
            CASE WHEN p.filesize>0 THEN p.filesize WHEN p.filesize_reported>0 THEN p.filesize_reported ELSE NULL END AS size_bytes,
            CASE WHEN regexp_full_match(p.md5,'[0-9a-fA-F]{32}') THEN lower(p.md5)
              WHEN regexp_full_match(p.md5_reported,'[0-9a-fA-F]{32}') THEN lower(p.md5_reported) ELSE NULL END AS md5,
            CASE WHEN regexp_full_match(p.md5,'[0-9a-fA-F]{32}') THEN false
              WHEN regexp_full_match(p.md5_reported,'[0-9a-fA-F]{32}') THEN true ELSE NULL END AS md5_is_reported,
            CASE WHEN starts_with(p.cover_url,'https://') THEN p.cover_url ELSE NULL END AS cover_url,
            nullif(trim(p.edition),'') AS edition, nullif(trim(p.pages),'') AS pages,
            nullif(trim(p.series),'') AS series, nullif(trim(p.volume),'') AS volume,
            CASE WHEN p.unavailable=1 THEN true WHEN p.unavailable=0 THEN false ELSE NULL END AS unavailable
          FROM read_parquet(?) p INNER JOIN titles t ON p.title=t.title
        """,[[str(p) for p in source_paths]])
        count=con.execute("SELECT count(*) FROM records").fetchone()[0]
        mismatches=con.execute("SELECT count(*) FROM titles t LEFT JOIN (SELECT title_id,count(*) AS n FROM records GROUP BY title_id) r USING(title_id) WHERE t.expected<>coalesce(r.n,0)").fetchone()[0]
        assert count==meta["title_records"] and mismatches==0,(count,mismatches)
        print(f"Verified {count:,} edition records against every existing title count",flush=True)
        cursor=con.execute("SELECT r.*,t.title FROM records r JOIN titles t USING(title_id) ORDER BY r.title_id,r.source_id")
        rows_total=0;pg_count=0;pg_ids=set();block=-1;groups=[]
        while True:
            rows=cursor.fetchmany(50000)
            if not rows:break
            for row in rows:
                i,*fields,title=row
                b=i//meta["title_block_size"];pos=i%meta["title_block_size"]
                if b!=block:
                    if block>=0:gzjson(tmp/"blocks"/f"{block:04d}.json.gz",groups)
                    block=b;groups=[[] for _ in range(min(meta["title_block_size"],meta["distinct_titles"]-block*meta["title_block_size"]))]
                pgids=pg_matches(title,fields[1],pg)
                if pgids:pg_count+=1;pg_ids.update(pgids)
                groups[pos].append([*fields,pgids]);rows_total+=1
        if block>=0:gzjson(tmp/"blocks"/f"{block:04d}.json.gz",groups)
        assert rows_total==count and block+1==meta["title_blocks"]
        print(f"Wrote {block+1:,} record blocks; {pg_count:,} source records with Gutenberg title+author matches",flush=True)
        author_terms=write_author_index(con,tmp/"authors")
        print("Author terms",author_terms,flush=True)
        facets=write_facets(con,tmp/"facets")
        con.close()
    files=pg_files(pg_rdf,pg_ids) if pg_rdf else {}
    gzjson(tmp/"gutenberg-files.json.gz",files)
    print(f"Verified official Gutenberg RDF file records for {len(files):,} distinct works",flush=True)
    size=sum(p.stat().st_size for p in tmp.rglob("*") if p.is_file())
    manifest={"version":1,"complete":not sample,"source_snapshot":meta.get("source_snapshot"),"source_records":count,"distinct_titles":meta["distinct_titles"],"blocks":meta["title_blocks"],"block_size":meta["title_block_size"],"fields":FIELDS,"author_buckets":BUCKETS,"author_terms":author_terms,"gutenberg_matched_records":pg_count,"gutenberg_catalog":PG,"gutenberg_rdf":PG_RDF,"gutenberg_verified_file_works":len(files),"facets":facets,"compressed_data_bytes":size}
    (tmp/"manifest.json").write_text(json.dumps(manifest,ensure_ascii=False,separators=(",",":"))+"\n",encoding="utf-8")
    if output.exists():shutil.rmtree(output)
    tmp.replace(output)
    print("Record data bytes",size,flush=True)
    print("Metadata manifest successfully written",flush=True)

if __name__=="__main__":
    p=argparse.ArgumentParser()
    p.add_argument("--web",type=Path,default=ROOT/"web-data")
    p.add_argument("--source-dir",type=Path)
    p.add_argument("--pg-csv",type=Path)
    p.add_argument("--pg-rdf",type=Path)
    p.add_argument("--output",type=Path,default=ROOT/"web-data"/"editions")
    p.add_argument("--sample",action="store_true")
    a=p.parse_args()
    with tempfile.TemporaryDirectory() as td:
        td=Path(td)
        paths=sorted(a.source_dir.glob("*.parquet")) if a.source_dir else assets_to(td)
        assert paths and (a.sample or len(paths)==18)
        pg=a.pg_csv or td/"pg_catalog.csv"
        if not a.pg_csv:download(PG,pg)
        rdf=a.pg_rdf
        if not rdf and not a.sample:
            rdf=td/"rdf-files.tar.bz2";download(PG_RDF,rdf)
        build(a.web,a.output,paths,pg,a.sample,rdf)
