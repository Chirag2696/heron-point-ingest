import hmac
import json
import logging
import os
import time
from contextlib import asynccontextmanager
from datetime import date, datetime
from pathlib import Path
from typing import Any, Literal
from uuid import uuid4

from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from pydantic import BaseModel, Field

from .core import (
    UTC,
    Store,
    iso,
    norm,
    timestamp,
    MEASURE_YEAR_END,
    OPERATIONS_TZ,
    deadline_boost,
    contact_on_date,
)

LOG = logging.getLogger("heron")
logging.getLogger("httpx").setLevel(logging.WARNING)
logging.basicConfig(level=logging.INFO, format="%(message)s")
BASE = Path(__file__).resolve().parents[1]
DEMO_TENANT = "heron-point"


class Document(BaseModel):
    kind: Literal["member", "claim", "metadata"]
    document: Any


class Ingest(BaseModel):
    documents: list[Document] = Field(min_length=1,max_length=100)


class Outcome(BaseModel):
    member_key: str | None = Field(default=None,max_length=128)
    outcome: Literal["reached", "voicemail", "no_answer", "wrong_number"]
    logged_at: str | None = None
    event_id: str | None = Field(default=None,min_length=1,max_length=128)


def create_app(db_path=None, data_dir=None, tokens=None):
    token_map=tokens if tokens is not None else json.loads(os.environ.get("TENANT_TOKENS",'{"heron-point":"synthetic-demo-token"}'))
    if not token_map or any(not isinstance(v,str) or not v for v in token_map.values()) or len(set(token_map.values()))!=len(token_map):
        raise ValueError("Configure distinct non-empty tokens per tenant")
    db=Store(db_path or os.environ.get("DB_PATH",str(BASE/"var"/"heron.db")))
    source=Path(data_dir or os.environ.get("DATA_DIR",str(BASE/"data")))
    ready=False

    @asynccontextmanager
    async def lifespan(app):
        nonlocal ready
        if DEMO_TENANT in token_map:
            summary=db.seed(DEMO_TENANT,source)
            LOG.info(json.dumps({"event":"seed_complete",**summary}))
        ready=True
        yield
        ready=False

    api=FastAPI(title="Heron Point Member Service",version="1.0.0",lifespan=lifespan)
    api.state.store=db
    bearer=HTTPBearer(auto_error=False)

    def tenant_auth(credentials: HTTPAuthorizationCredentials | None=Depends(bearer)):
        if credentials:
            for tenant,token in token_map.items():
                if hmac.compare_digest(credentials.credentials.encode(),token.encode()):
                    return tenant
        raise HTTPException(401,"Valid bearer token required",headers={"WWW-Authenticate":"Bearer"})

    @api.middleware("http")
    async def safe_log(request: Request,call_next):
        start=time.perf_counter()
        status=500
        try:
            response=await call_next(request)
            status=response.status_code
            response.headers["Cache-Control"]="no-store"
            return response
        finally:
            route=request.scope.get("route")
            LOG.info(json.dumps({"event":"http_request","method":request.method,"route":getattr(route,"path","unmatched"),"status":status,"duration_ms":round((time.perf_counter()-start)*1000,2)}))

    @api.get("/healthz")
    def health():
        return {"status":"ok"}

    @api.get("/readyz")
    def readiness():
        try:
            with db.connect() as c:c.execute("SELECT 1").fetchone()
            if ready:return {"status":"ready"}
        except Exception:pass
        return JSONResponse({"status":"not_ready"},status_code=503)

    @api.get("/")
    @api.get("/admin",response_class=HTMLResponse)
    def admin():
        return HTMLResponse("""<!doctype html><html lang="en"><meta charset="utf-8"><title>Heron Point service status</title>
<style>body{font:16px system-ui;max-width:680px;margin:72px auto;padding:0 24px;color:#172b36;background:#f5f8fa}main{background:white;border:1px solid #d5e1e5;border-radius:12px;padding:28px}input,button{padding:10px;font:inherit}pre{white-space:pre-wrap}a{color:#14645e}</style><main><h1>Heron Point</h1><p>Synthetic member ingestion service</p><p>For the public synthetic-data demo, use the bearer token <code>synthetic-demo-token</code> in the API docs or status form.</p><p><a href="/healthz">Health</a> · <a href="/readyz">Readiness</a> · <a href="/docs">API documentation</a></p>
<label for="token">Bearer token</label><p><input id="token" type="password" autocomplete="off"><button id="load">Load status</button></p><pre id="status" aria-live="polite">Enter a token to view tenant totals.</pre></main>
<script>document.getElementById('load').onclick=async()=>{const o=document.getElementById('status');try{const r=await fetch('/v1/status',{headers:{Authorization:'Bearer '+document.getElementById('token').value}});o.textContent=JSON.stringify(await r.json(),null,2)}catch(e){o.textContent='Status unavailable'}};</script></html>""")

    @api.get("/v1/status")
    def status(tenant=Depends(tenant_auth)):
        return db.status(tenant)

    @api.get("/metrics")
    def metrics(tenant=Depends(tenant_auth)):
        return db.status(tenant)

    @api.post("/v1/ingest")
    def ingest(body: Ingest,tenant=Depends(tenant_auth)):
        result=db.ingest(tenant,[(x.kind,x.document) for x in body.documents])
        LOG.info(json.dumps({"event":"ingest","accepted":result["accepted"],"replayed":result["replayed"],"quarantine_count":result["quarantine_count"]}))
        return result

    def find(c,tenant,ident):
        member=db.lookup(c,tenant,ident)
        if member is None:raise HTTPException(404,"Member not found")
        return member

    def listing(tenant,care_manager,page,page_size,query=None,worklist=False):
        with db.connect() as c:
            sql="SELECT payload FROM members WHERE tenant=?"
            args=[tenant]
            if care_manager is not None:
                sql+=" AND manager=?";args.append(care_manager)
            ref=db.reference_time(c,tenant)
            rows=[db.enrich(c,tenant,json.loads(r[0]),ref) for r in c.execute(sql,args)]
            if query:
                q=norm(query)
                rows=[m for m in rows if any(q in norm(v) for v in (m["first_name"],m["last_name"],f'{m["first_name"]} {m["last_name"]}',m["id"],*m["member_keys"]))]
            if worklist:
                rows=[m for m in rows if not m["do_not_contact"] and m["open_gaps"]]
                rows.sort(key=lambda m:(-m["priority"],m["id"]))
            else:rows.sort(key=lambda m:m["id"])
            total=len(rows)
            return {"as_of":iso(ref),"page":page,"page_size":page_size,"total":total,"total_pages":(total+page_size-1)//page_size,"data":rows[(page-1)*page_size:page*page_size]}

    @api.get("/v1/members")
    def members(care_manager:str|None=None,page:int=Query(1,ge=1),page_size:int=Query(25,ge=1,le=100),tenant=Depends(tenant_auth)):
        return listing(tenant,care_manager,page,page_size)

    class Search(BaseModel):
        query:str=Field(min_length=1,max_length=100)
        care_manager:str|None=None
        page:int=Field(1,ge=1)
        page_size:int=Field(25,ge=1,le=100)

    @api.post("/v1/members/search")
    def search(body:Search,tenant=Depends(tenant_auth)):
        # Sensitive names/search values go in body, not URLs.
        return listing(tenant,body.care_manager,body.page,body.page_size,body.query)

    @api.get("/v1/members/{ident}")
    def member(ident:str,tenant=Depends(tenant_auth)):
        with db.connect() as c:return db.enrich(c,tenant,find(c,tenant,ident),db.reference_time(c,tenant))

    @api.get("/v1/worklist")
    def worklist(care_manager:str,page:int=Query(1,ge=1),page_size:int=Query(25,ge=1,le=100),tenant=Depends(tenant_auth)):
        return listing(tenant,care_manager,page,page_size,worklist=True)

    @api.get(
        "/v1/worklist/today",
        summary="Today's 20 for one care manager"
    )
    def todays_twenty(
        care_manager: str = Query(..., min_length=1),
        as_of_date: date | None = Query(None),
        tenant=Depends(tenant_auth)
    ):
        selected_date = (
            as_of_date
            or datetime.now(OPERATIONS_TZ).date()
        )

        days_remaining = (
            MEASURE_YEAR_END - selected_date
        ).days

        with db.connect() as c:
            ref = db.reference_time(c, tenant)
            rows = []
            already_contacted = 0

            records = c.execute(
                """
                SELECT payload
                FROM members
                WHERE tenant=? AND manager=?
                """,
                (tenant, care_manager)
            )

            for record in records:
                member = db.enrich(
                    c, tenant, json.loads(record[0]), ref
                )

                # Preserve existing contact safety rules.
                if (
                    member["do_not_contact"]
                    or not member["open_gaps"]
                ):
                    continue

                # Avoid contacting the same member again today.
                history = db.history(c, tenant, member)

                contacted_today = (
                    contact_on_date(
                        member["last_contact_at"],
                        selected_date
                    )
                    or any(
                        contact_on_date(
                            event["logged_at"],
                            selected_date
                        )
                        for event in history
                    )
                )

                if contacted_today:
                    already_contacted += 1
                    continue

                boost = deadline_boost(
                    len(member["open_gaps"]),
                    selected_date
                )

                member["deadline_boost"] = boost
                member["adjusted_priority"] = (
                    member["priority"] + boost
                )

                rows.append(member)

            # Deterministic ordering when scores are equal.
            rows.sort(
                key=lambda m: (
                    -m["adjusted_priority"], m["id"]
                )
            )

            return {
                "care_manager": care_manager,
                "as_of_date": selected_date.isoformat(),
                "timezone": "America/Chicago",
                "base_priority_as_of": iso(ref),
                "measure_year_end":
                    MEASURE_YEAR_END.isoformat(),
                "days_remaining": days_remaining,
                "boost_active":
                    0 <= days_remaining < 30,
                "limit": 20,
                "eligible_count": len(rows),
                "excluded_contacted_today":
                    already_contacted,
                "count": min(20, len(rows)),
                "data": rows[:20]
            }
    
    @api.get("/v1/metadata")
    def metadata(tenant=Depends(tenant_auth)):
        with db.connect() as c:
            row=c.execute("SELECT payload FROM events WHERE tenant=? AND kind='metadata' ORDER BY hash LIMIT 1",(tenant,)).fetchone()
            if row is None:raise HTTPException(404,"Metadata unavailable")
            return json.loads(row[0])

    @api.get("/v1/claims/recent")
    def recent_claims(tenant=Depends(tenant_auth)):
        with db.connect() as c:return {"data":[json.loads(r[0]) for r in c.execute("SELECT payload FROM events WHERE tenant=? AND kind='claim' ORDER BY hash",(tenant,))]}

    def save_outcome(tenant,ident,body):
        dt=timestamp(body.logged_at) if body.logged_at is not None else datetime.now(UTC)
        if not dt or dt>datetime.now(UTC):
            raise HTTPException(422,"logged_at must be a valid non-future timezone-aware timestamp")
        with db.connect(True) as c:
            m=find(c,tenant,ident)
            event=body.event_id or str(uuid4())
            old=c.execute("SELECT * FROM outreach WHERE tenant=? AND event_id=?",(tenant,event)).fetchone()
            if old:
                if old["member_key"] not in m["member_keys"] or old["outcome"]!=body.outcome or (body.logged_at is not None and old["logged_at"]!=iso(dt)):
                    raise HTTPException(409,"Event ID already used with different data")
                return {"event_id":event,"logged_at":old["logged_at"],"outcome":old["outcome"],"replayed":True}
            if db.enrich(c,tenant,m,db.reference_time(c,tenant))["do_not_contact"]:
                raise HTTPException(409,"Member is not eligible for outreach")
            c.execute("INSERT INTO outreach VALUES(?,?,?,?,?)",(tenant,event,m["member_key"],iso(dt),body.outcome))
            return {"event_id":event,"logged_at":iso(dt),"outcome":body.outcome,"replayed":False}

    @api.post("/v1/members/{ident}/outreach",status_code=201)
    def outreach(ident:str,body:Outcome,tenant=Depends(tenant_auth)):
        if body.member_key and body.member_key!=ident:raise HTTPException(422,"Use either path ID or matching member_key")
        return save_outcome(tenant,ident,body)

    @api.post("/v1/outcomes",status_code=201)
    def outcome(body:Outcome,tenant=Depends(tenant_auth)):
        if not body.member_key:raise HTTPException(422,"member_key required")
        return save_outcome(tenant,body.member_key,body)

    @api.get("/v1/members/{ident}/outreach")
    def history(ident:str,tenant=Depends(tenant_auth)):
        with db.connect() as c:return {"data":db.history(c,tenant,find(c,tenant,ident))}

    return api


app=create_app()
