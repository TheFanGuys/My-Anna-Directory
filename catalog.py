#!/usr/bin/env python3
"""Create and search a title-only index. Python 3.10+, SQLite FTS5, no dependencies."""
from pathlib import Path
import csv, gzip, json, sqlite3, argparse, re, sys, time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit, parse_qs

ROOT=Path(__file__).resolve().parent
DEFAULT_DB=ROOT/"titles.sqlite"
DATA=ROOT/"data"

def connect(p,read_only=False):
    c=sqlite3.connect(f"{p.resolve().as_uri()}?mode=ro" if read_only else p,uri=read_only,timeout=30)
    c.row_factory=sqlite3.Row
    return c

def build(db, data=DATA):
    files=sorted(data.glob("*.titles.csv.gz"))
    if not files: raise SystemExit("No title shards found in data/")
    tmp=db.with_suffix(".building.sqlite")
    if tmp.exists(): raise SystemExit(f"Remove incomplete temporary index first: {tmp}")
    c=connect(tmp)
    c.executescript("""
    PRAGMA journal_mode=OFF;
    PRAGMA synchronous=OFF;
    PRAGMA temp_store=FILE;
    PRAGMA cache_size=-196608;
    CREATE TABLE titles(id INTEGER PRIMARY KEY, title TEXT NOT NULL, occurrences INTEGER NOT NULL DEFAULT 1);
    CREATE UNIQUE INDEX unique_title ON titles(title);
    CREATE TABLE metadata(key TEXT PRIMARY KEY,value TEXT);
    """)
    total=0
    for file in files:
        n=0
        with gzip.open(file,"rt",encoding="utf-8",newline="") as f:
            reader=csv.DictReader(f)
            if reader.fieldnames!=["title"]: raise ValueError(f"Unexpected columns: {file}")
            batch=[]
            for row in reader:
                title=row["title"]
                if title and title.strip():
                    batch.append((title,)); n+=1
                if len(batch)>=20000:
                    c.executemany("INSERT INTO titles(title) VALUES(?) ON CONFLICT(title) DO UPDATE SET occurrences=occurrences+1",batch)
                    batch=[]
            if batch:
                c.executemany("INSERT INTO titles(title) VALUES(?) ON CONFLICT(title) DO UPDATE SET occurrences=occurrences+1",batch)
        c.commit(); total+=n
        print(f"{file.name}: {n:,} titles; cumulative {total:,}",flush=True)
    unique=c.execute("SELECT COUNT(*) FROM titles").fetchone()[0]
    print(f"Indexing {unique:,} unique exact title strings...",flush=True)
    c.execute("CREATE VIRTUAL TABLE title_fts USING fts5(title, content='titles', content_rowid='id', tokenize='unicode61 remove_diacritics 2')")
    c.execute("INSERT INTO title_fts(title_fts) VALUES('rebuild')")
    c.execute("CREATE INDEX title_alpha ON titles(title COLLATE NOCASE,id)")
    md={"records":total,"unique_titles":unique,"shards":len(files)}
    c.executemany("INSERT INTO metadata VALUES (?,?)",[(k,str(v)) for k,v in md.items()])
    c.commit()
    assert c.execute("PRAGMA quick_check").fetchone()[0]=="ok"
    c.close()
    tmp.replace(db)
    print(json.dumps(md,indent=2),flush=True)
    return md

def query(c,q="",mode="words",page=1):
    page=max(1,min(10000000,int(page))); size=50; offset=(page-1)*size
    q=q.strip()[:500]
    fields="t.title,t.occurrences"
    if not q:
        sql=f"SELECT {fields} FROM titles t ORDER BY t.title COLLATE NOCASE,t.id LIMIT ? OFFSET ?"; args=[]
    elif mode=="contains":
        # Parameterized literal search, avoiding SQL wildcard interpretation.
        # SQLite LIKE is case insensitive for ASCII; Unicode token search is available in words mode.
        escaped=q.replace("\\","\\\\").replace("%","\\%").replace("_","\\_")
        sql=f"SELECT {fields} FROM titles t WHERE t.title LIKE ? ESCAPE '\\' ORDER BY t.title COLLATE NOCASE,t.id LIMIT ? OFFSET ?"; args=["%"+escaped+"%"]
    elif mode=="starts":
        escaped=q.replace("\\","\\\\").replace("%","\\%").replace("_","\\_")
        sql=f"SELECT {fields} FROM titles t WHERE t.title LIKE ? ESCAPE '\\' ORDER BY t.title COLLATE NOCASE,t.id LIMIT ? OFFSET ?"; args=[escaped+"%"]
    else:
        # Quoted prefix terms, not user-provided FTS operators.
        words=re.findall(r"[^\W_]+",q,flags=re.UNICODE)
        if not words: return query(c,q,"contains",page)
        expression=" AND ".join('"'+x.replace('"','""')+'"*' for x in words[:25])
        sql=f"SELECT {fields} FROM title_fts JOIN titles t ON t.id=title_fts.rowid WHERE title_fts MATCH ? ORDER BY title_fts.rank,t.id LIMIT ? OFFSET ?";args=[expression]
    rows=[dict(r) for r in c.execute(sql,args+[size+1,offset])]
    return {"titles":rows[:size],"page":page,"has_more":len(rows)>size}

def serve(db, host, port):
    if not db.exists():build(db)
    index=(ROOT/"local.html").read_bytes()
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            u=urlsplit(self.path); p=parse_qs(u.query)
            if u.path=="/":
                self.send_response(200);self.send_header("Content-Type","text/html; charset=utf-8")
                self.send_header("Content-Length",str(len(index)));self.end_headers();self.wfile.write(index);return
            if u.path not in ("/api/search","/api/stats"):
                self.send_error(404);return
            try:
                with connect(db,True) as c:
                    if u.path=="/api/stats": data={r["key"]:int(r["value"]) for r in c.execute("SELECT * FROM metadata")}
                    else:data=query(c,p.get("q",[""])[0],p.get("mode",["words"])[0],int(p.get("page",["1"])[0]))
                b=json.dumps(data,ensure_ascii=False).encode()
                self.send_response(200);self.send_header("Content-Type","application/json; charset=utf-8");self.send_header("Cache-Control","no-store")
                self.send_header("Content-Length",str(len(b)));self.end_headers();self.wfile.write(b)
            except (ValueError,sqlite3.Error) as e:
                self.send_error(400,"Invalid query or unavailable index")
    server=ThreadingHTTPServer((host,port),Handler)
    print(f"Open http://localhost:{port} in a browser. Ctrl+C to stop.",flush=True)
    try:server.serve_forever()
    except KeyboardInterrupt:pass

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("command",choices=["build","serve","stats"],default="serve",nargs="?")
    p.add_argument("--db",type=Path,default=DEFAULT_DB)
    p.add_argument("--host",default="127.0.0.1")
    p.add_argument("--port",type=int,default=8765)
    a=p.parse_args()
    if a.command=="build":build(a.db)
    elif a.command=="stats":
        with connect(a.db,True) as c:print(dict(c.execute("SELECT * FROM metadata").fetchall()))
    else:serve(a.db,a.host,a.port)
