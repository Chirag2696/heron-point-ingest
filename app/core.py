"""Deterministic tenant-scoped ingestion and reconciliation for synthetic exports."""
import hashlib
import json
import re
import sqlite3
import unicodedata
from collections import defaultdict
from contextlib import contextmanager
from datetime import date, datetime, timezone
from zoneinfo import ZoneInfo
from pathlib import Path

UTC = timezone.utc
CUTOFF = datetime(2026, 12, 16, tzinfo=UTC)
AS_OF = CUTOFF
MEASURE_YEAR_END = date(2026, 12, 31)
OPERATIONS_TZ = ZoneInfo("America/Chicago")
GAPS = {"CBP", "EED"}
# Only stakeholder-confirmed variants. Add approved aliases deliberately.
NICKNAMES = {"kate": "katherine", "katherine": "katherine"}
OUTCOMES = {"reached", "voicemail", "no_answer", "wrong_number"}
# No supplied claim explicitly establishes gap closure.
CLOSURE_CODES = {}  # configure only after validated clinical/data-owner mapping
FIELDS = (
    "first_name", "last_name", "sex", "birth_year", "preferred_language",
    "phone", "care_manager", "risk_tier", "open_gaps", "outreach_consent",
    "enrollment_status",
)


def canonical(obj):
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)


def digest(obj):
    return hashlib.sha256(canonical(obj).encode()).hexdigest()


def norm(value):
    return " ".join(unicodedata.normalize("NFKC", str(value or "")).casefold().split())


def phone(value):
    digits = re.sub(r"[^0-9]", "", str(value or ""))
    if len(digits) == 11 and digits.startswith("1"):
        digits = digits[1:]
    return digits if len(digits) == 10 else ""


def timestamp(value):
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        return parsed.astimezone(UTC) if parsed.tzinfo else None
    except ValueError:
        return None


def iso(dt):
    return dt.isoformat().replace("+00:00", "Z") if dt else None


def rank_time(row):
    dt = timestamp(row.get("last_contact_at"))
    if dt and dt < CUTOFF:
        return (2, dt, digest(row))
    if row.get("last_contact_at") is None:
        return (1, datetime.min.replace(tzinfo=UTC), digest(row))
    return (0, datetime.min.replace(tzinfo=UTC), digest(row))


def identity(row):
    first = norm(row.get("first_name"))
    last = norm(row.get("last_name"))
    year = row.get("birth_year")
    ph = phone(row.get("phone"))
    return (last, year, ph, NICKNAMES.get(first, first)) if first and last and year and ph else None


def validate_member(row):
    if not isinstance(row, dict):
        return "not_an_object"
    if not isinstance(row.get("member_key"), str) or not re.fullmatch(r"SYN-M-\d+", row["member_key"]):
        return "invalid_member_key"
    if row.get("birth_year") is not None and (type(row["birth_year"]) is not int or not 1900 <= row["birth_year"] <= 2026):
        return "invalid_birth_year"
    if row.get("risk_tier") is not None and (type(row["risk_tier"]) is not int or not 1 <= row["risk_tier"] <= 4):
        return "invalid_risk_tier"
    gaps = row.get("open_gaps")
    if gaps is not None and (not isinstance(gaps, list) or any(not isinstance(g, str) or g not in GAPS for g in gaps)):
        return "invalid_gaps"
    for field, allowed in (("outreach_consent", {"granted", "revoked", "unknown"}), ("enrollment_status", {"active", "pending", "deceased"}), ("last_contact_outcome", OUTCOMES)):
        value = row.get(field)
        if value is not None and (not isinstance(value, str) or value not in allowed):
            return "invalid_" + field
    for field in ("first_name", "last_name", "sex", "preferred_language", "phone", "care_manager"):
        if row.get(field) is not None and not isinstance(row[field], str):
            return "invalid_" + field
    return None


def validate_claim(row):
    if not isinstance(row, dict) or not isinstance(row.get("member_key"), str) or not isinstance(row.get("code"), str):
        return "invalid_claim"
    try:
        from datetime import date
        service = date.fromisoformat(row["service_date"])
        received = date.fromisoformat(row["received_date"])
        if received < service:
            return "claim_received_before_service"
    except (TypeError, ValueError, KeyError):
        return "invalid_claim_date"
    return None


SCHEMA = """
CREATE TABLE IF NOT EXISTS events(tenant TEXT NOT NULL, kind TEXT NOT NULL, hash TEXT NOT NULL, payload TEXT NOT NULL, PRIMARY KEY(tenant,kind,hash));
CREATE TABLE IF NOT EXISTS quarantine(tenant TEXT NOT NULL, kind TEXT NOT NULL, hash TEXT NOT NULL, reason TEXT NOT NULL, payload TEXT NOT NULL, PRIMARY KEY(tenant,kind,hash,reason));
CREATE TABLE IF NOT EXISTS members(tenant TEXT NOT NULL, id TEXT NOT NULL, manager TEXT, payload TEXT NOT NULL, PRIMARY KEY(tenant,id));
CREATE INDEX IF NOT EXISTS members_manager ON members(tenant,manager);
CREATE TABLE IF NOT EXISTS aliases(tenant TEXT NOT NULL, member_key TEXT NOT NULL, id TEXT NOT NULL, PRIMARY KEY(tenant,member_key), FOREIGN KEY(tenant,id) REFERENCES members(tenant,id));
CREATE TABLE IF NOT EXISTS outreach(tenant TEXT NOT NULL, event_id TEXT NOT NULL, member_key TEXT NOT NULL, logged_at TEXT NOT NULL, outcome TEXT NOT NULL, PRIMARY KEY(tenant,event_id));
CREATE INDEX IF NOT EXISTS outreach_member ON outreach(tenant,member_key);
"""


class Store:
    def __init__(self, path):
        self.path = str(path)
        Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        c = sqlite3.connect(self.path, timeout=15)
        try:
            c.execute("PRAGMA journal_mode=WAL")
            c.executescript(SCHEMA)
        finally:
            c.close()

    @contextmanager
    def connect(self, write=False):
        c = sqlite3.connect(self.path, timeout=15, isolation_level=None)
        c.row_factory = sqlite3.Row
        c.execute("PRAGMA foreign_keys=ON")
        c.execute("PRAGMA busy_timeout=15000")
        try:
            c.execute("BEGIN IMMEDIATE" if write else "BEGIN")
            yield c
            c.commit()
        except BaseException:
            c.rollback()
            raise
        finally:
            c.close()

    def quarantine(self, c, tenant, kind, obj, reason):
        c.execute("INSERT OR IGNORE INTO quarantine VALUES(?,?,?,?,?)", (tenant,kind,digest(obj),reason,canonical(obj)))

    def ingest(self, tenant, documents):
        accepted = replayed = 0
        with self.connect(True) as c:
            for kind, document in documents:
                if kind == "metadata":
                    if not isinstance(document, dict) or not isinstance(document.get("fields"), dict):
                        self.quarantine(c, tenant, kind, document, "invalid_metadata")
                        continue
                    rows = [document]
                elif kind in {"member", "claim"} and isinstance(document, dict) and isinstance(document.get("data"), list):
                    if kind == "member" and document.get("snapshot_date") != "2026-12-15":
                        self.quarantine(c, tenant, kind, document, "unexpected_snapshot")
                        continue
                    rows = document["data"]
                else:
                    self.quarantine(c, tenant, kind, document, "invalid_envelope")
                    continue
                for row in rows:
                    reason = validate_member(row) if kind == "member" else validate_claim(row) if kind == "claim" else None
                    if reason:
                        self.quarantine(c, tenant, kind, row, reason)
                        continue
                    key = digest(row)
                    inserted = c.execute("INSERT OR IGNORE INTO events VALUES(?,?,?,?)", (tenant,kind,key,canonical(row))).rowcount
                    accepted += inserted
                    replayed += 1-inserted
                    if kind == "member" and row.get("last_contact_at") is not None and rank_time(row)[0] == 0:
                        self.quarantine(c, tenant, kind, row, "invalid_or_future_contact_timestamp")
            if accepted:
                self.rebuild(c,tenant)
            result = self.status(tenant,c)
        return {"accepted": accepted, "replayed": replayed, **result}

    def seed(self, tenant, directory):
        documents=[]
        paths=[*(sorted(Path(directory).glob("members_page_*.json"))),Path(directory)/"recent_claims.json",Path(directory)/"metadata.json"]
        for path in paths:
            kind="member" if path.name.startswith("members") else "claim" if "claims" in path.name else "metadata"
            try:
                obj=json.loads(path.read_text())
            except (OSError,ValueError):
                obj={"invalid_file":path.name}
            documents.append((kind,obj))
        return self.ingest(tenant,documents)

    def rebuild(self,c,tenant):
        by_key=defaultdict(list)
        for x in c.execute("SELECT payload FROM events WHERE tenant=? AND kind='member'",(tenant,)):
            row=json.loads(x[0])
            by_key[row["member_key"]].append(row)
        groups=defaultdict(list)
        for key,rows in by_key.items():
            # Identity uses the best available record rather than chaining old demographics.
            best=max(rows,key=rank_time)
            ident=identity(best)
            groups[("identity",*ident) if ident else ("key",key)].extend(rows)
        base_groups=defaultdict(set)
        for group in groups:
            if group[0]=="identity":
                base_groups[group[1:4]].add(group[-1])
        c.execute("DELETE FROM aliases WHERE tenant=?",(tenant,))
        c.execute("DELETE FROM members WHERE tenant=?",(tenant,))
        claims=defaultdict(list)
        for x in c.execute("SELECT payload FROM events WHERE tenant=? AND kind='claim'",(tenant,)):
            claim=json.loads(x[0])
            claims[claim["member_key"]].append(claim)
        for group,rows in groups.items():
            ordered=sorted(rows,key=rank_time,reverse=True)
            keys=sorted({r["member_key"] for r in rows})
            gid="g-"+digest([tenant,keys[0]])[:24]
            valid=[r for r in ordered if rank_time(r)[0]>0]
            # Suspect events cannot supply values to a valid record, even for null backfill.
            candidates=valid or ordered
            merged={f:next((r[f] for r in candidates if r.get(f) is not None),None) for f in FIELDS}
            flags=[]
            if any(rank_time(r)[0]==0 for r in rows):flags.append("suspect_contact_timestamp")
            if group[0]=="key":flags.append("incomplete_identity")
            elif len(base_groups[group[1:4]])>1:flags.append("ambiguous_identity")
            top_rank=rank_time(candidates[0])[:2]
            tied=[r for r in candidates if rank_time(r)[:2]==top_rank]
            if len(tied)>1 and any(len({canonical(r.get(f)) for r in tied if r.get(f) is not None})>1 for f in (*FIELDS,"last_contact_outcome") if f!="first_name"):
                flags.append("equal_time_conflict")
            # Most conservative status wins on any unresolved conflicting safety signals.
            if any(r.get("outreach_consent")=="revoked" for r in rows):
                merged["outreach_consent"]="revoked"
            if any(r.get("enrollment_status")=="deceased" for r in rows):
                merged["enrollment_status"]="deceased"
            contact=next((r for r in ordered if rank_time(r)[0]==2),None)
            merged["last_contact_at"]=iso(timestamp(contact["last_contact_at"])) if contact else None
            merged["last_contact_outcome"]=contact.get("last_contact_outcome") if contact else None
            all_claims=[claim for key in keys for claim in claims[key]]
            gaps=set(merged["open_gaps"] or [])
            for claim in all_claims:
                code=CLOSURE_CODES.get(claim["code"])
                if code and claim.get("note")=="gap_closed" and claim["service_date"].startswith("2026"):
                    gaps.discard(code)
            merged["open_gaps"]=sorted(gaps)
            merged.update(id=gid,member_key=keys[0],member_keys=keys,review_flags=flags,claim_count=len(all_claims))
            c.execute("INSERT INTO members VALUES(?,?,?,?)",(tenant,gid,merged["care_manager"],canonical(merged)))
            c.executemany("INSERT INTO aliases VALUES(?,?,?)",[(tenant,key,gid) for key in keys])

    def status(self,tenant,c=None):
        if c is None:
            with self.connect() as conn:return self.status(tenant,conn)
        out={r[0]:r[1] for r in c.execute("SELECT kind,count(*) FROM events WHERE tenant=? GROUP BY kind",(tenant,))}
        return {"member_events":out.get("member",0),"claims":out.get("claim",0),"metadata_documents":out.get("metadata",0),
                "golden_records":c.execute("SELECT count(*) FROM members WHERE tenant=?",(tenant,)).fetchone()[0],
                "quarantine_count":c.execute("SELECT count(*) FROM quarantine WHERE tenant=?",(tenant,)).fetchone()[0],
                "outreach_count":c.execute("SELECT count(*) FROM outreach WHERE tenant=?",(tenant,)).fetchone()[0]}

    def lookup(self,c,tenant,ident):
        row=c.execute("SELECT payload FROM members WHERE tenant=? AND id=?",(tenant,ident)).fetchone()
        if row is None:
            row=c.execute("SELECT m.payload FROM aliases a JOIN members m ON m.tenant=a.tenant AND m.id=a.id WHERE a.tenant=? AND a.member_key=?",(tenant,ident)).fetchone()
        return json.loads(row[0]) if row else None

    def reference_time(self,c,tenant):
        times=[timestamp(r[0]) for r in c.execute("SELECT logged_at FROM outreach WHERE tenant=?",(tenant,))]
        return max([AS_OF,*(t for t in times if t)])

    def history(self,c,tenant,member):
        return [dict(r) for r in c.execute("SELECT o.event_id,o.logged_at,o.outcome FROM outreach o JOIN aliases a ON a.tenant=o.tenant AND a.member_key=o.member_key WHERE a.tenant=? AND a.id=? ORDER BY o.logged_at DESC,o.event_id",(tenant,member["id"]))]

    def enrich(self,c,tenant,member,as_of=AS_OF):
        history=self.history(c,tenant,member)
        latest=timestamp(member["last_contact_at"])
        for event in history:
            dt=timestamp(event["logged_at"])
            if dt and dt<=as_of and (latest is None or dt>latest):
                latest=dt
                member["last_contact_at"]=event["logged_at"]
                member["last_contact_outcome"]=event["outcome"]
        reasons=[]
        if member["enrollment_status"]!="active":reasons.append("not_active")
        if member["outreach_consent"]!="granted":reasons.append("consent_not_granted")
        if not phone(member["phone"]):reasons.append("missing_valid_phone")
        if member["last_contact_outcome"]=="wrong_number":reasons.append("wrong_number_review")
        if "suspect_contact_timestamp" in member["review_flags"] and not latest:reasons.append("suspect_contact")
        if any(f in member["review_flags"] for f in ("ambiguous_identity","incomplete_identity","equal_time_conflict")):reasons.append("identity_review")
        if member["risk_tier"] is None:reasons.append("missing_risk_tier")
        member["do_not_contact"]=bool(reasons)
        member["contact_block_reasons"]=reasons
        member["priority"]=priority(member["risk_tier"],len(member["open_gaps"]),latest,as_of)
        return member


def priority(risk,gaps,last,as_of=AS_OF):
    weeks=12 if last is None else min(12,max(0,int((as_of-last).total_seconds()//604800)))
    return (risk or 0)*gaps+weeks


def deadline_boost(
    open_gap_count: int,
    as_of_date: date,
    deadline: date = MEASURE_YEAR_END
) -> int:
    days_remaining = (deadline - as_of_date).days

    if 0 <= days_remaining < 30:
        return 3 * open_gap_count

    return 0


def contact_on_date(value, local_date: date) -> bool:
    logged = timestamp(value)

    return bool(
        logged
        and logged.astimezone(OPERATIONS_TZ).date()
        == local_date
    )