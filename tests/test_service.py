import json
import tempfile
import unittest
from datetime import timedelta
from pathlib import Path

from fastapi.testclient import TestClient
from app.core import AS_OF, Store, priority
from app.main import create_app

DATA=Path(__file__).resolve().parents[1]/"data"
TENANT="heron-point"
HEAD={"Authorization":"Bearer synthetic-demo-token"}
OTHER={"Authorization":"Bearer private-other-test-token"}

def member(key="SYN-M-000001",**changes):
    return {"member_key":key,"first_name":"Kate","last_name":"Example","phone":"(585) 555-0199","birth_year":1960,"risk_tier":2,"open_gaps":["CBP"],"last_contact_at":"2026-12-01T10:00:00Z","last_contact_outcome":"reached","outreach_consent":"granted","enrollment_status":"active","care_manager":"A",**changes}

def docs(*rows):
    return [("member",{"snapshot_date":"2026-12-15","data":list(rows)})]

class StoreTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory()
        self.db=Store(Path(self.tmp.name)/"test.db")
    def tearDown(self):self.tmp.cleanup()
    def get(self,key,tenant=TENANT):
        with self.db.connect() as c:return self.db.lookup(c,tenant,key)
    def test_seed_and_replay(self):
        first=self.db.seed(TENANT,DATA)
        second=self.db.seed(TENANT,DATA)
        self.assertEqual((first["member_events"],first["golden_records"],first["claims"],first["quarantine_count"]),(115,113,4,2))
        self.assertEqual(second["accepted"],0)
        self.assertEqual(second["replayed"],120)
        self.assertEqual(first["golden_records"],second["golden_records"])
        self.assertEqual(self.get("SYN-M-960334"),self.get("SYN-M-711003"))
        self.assertNotEqual(self.get("SYN-M-439439")["id"],self.get("SYN-M-988588")["id"])
        self.assertEqual(self.get("SYN-M-885648")["open_gaps"],["EED"])
    def test_event_time_order_and_null(self):
        first=member(risk_tier=1,preferred_language="es")
        latest=member(risk_tier=4,last_contact_at="2026-12-05T06:00:00-06:00",preferred_language=None)
        future=member(risk_tier=3,last_contact_at="2026-12-20T00:00:00Z",preferred_language="en")
        self.db.ingest(TENANT,docs(latest,future))
        self.db.ingest(TENANT,docs(first))
        m=self.get(first["member_key"])
        self.assertEqual((m["risk_tier"],m["preferred_language"],m["last_contact_at"]),(4,"es","2026-12-05T12:00:00Z"))
        self.assertIn("suspect_contact_timestamp",m["review_flags"])
        self.db.ingest("other",docs(first,future,latest))
        other=self.get(first["member_key"],"other")
        self.assertEqual({k:v for k,v in m.items() if k!="id"},{k:v for k,v in other.items() if k!="id"})
    def test_ties_and_nonmerge(self):
        a=member()
        b=member("SYN-M-000002",first_name="Katherine",last_contact_at="2026-12-01T04:00:00-06:00",risk_tier=4)
        c=member("SYN-M-000003",first_name="Arthur")
        d=member("SYN-M-000004",phone=None)
        self.db.ingest(TENANT,docs(a,b,c,d))
        self.assertEqual(self.get(a["member_key"]),self.get(b["member_key"]))
        self.assertIn("equal_time_conflict",self.get(a["member_key"])["review_flags"])
        self.assertNotEqual(self.get(a["member_key"])["id"],self.get(c["member_key"])["id"])
        self.assertNotEqual(self.get(a["member_key"])["id"],self.get(d["member_key"])["id"])
    def test_quarantine_and_tenant(self):
        a=member()
        invalid=member("SYN-M-000002",risk_tier=99)
        self.db.ingest(TENANT,docs(invalid,a))
        self.db.ingest(TENANT,docs(invalid,a))
        self.assertEqual(self.db.status(TENANT)["quarantine_count"],1)
        self.assertEqual(self.db.status(TENANT)["golden_records"],1)
        self.assertIsNone(self.get(a["member_key"],"other"))
        self.db.ingest("other",docs(a))
        self.assertNotEqual(self.get(a["member_key"])["id"],self.get(a["member_key"],"other")["id"])
    def test_priority(self):
        self.assertEqual(priority(4,2,None),20)
        self.assertEqual(priority(2,1,AS_OF-timedelta(days=20)),4)
        self.assertEqual(priority(3,2,AS_OF-timedelta(weeks=25)),18)
        self.assertEqual(priority(3,2,AS_OF+timedelta(days=1)),6)

class ApiTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory()
        self.path=Path(self.tmp.name)/"api.db"
        self.client=TestClient(create_app(self.path,DATA,{TENANT:"synthetic-demo-token","other":"private-other-test-token"}))
        self.client.__enter__()
    def tearDown(self):
        self.client.__exit__(None,None,None)
        self.tmp.cleanup()
    def test_auth_tenant_health(self):
        self.assertEqual(self.client.get("/healthz").status_code,200)
        self.assertEqual(self.client.get("/readyz").status_code,200)
        self.assertEqual(self.client.get("/v1/members").status_code,401)
        self.assertEqual(self.client.get("/v1/members/SYN-M-960334",headers=OTHER).status_code,404)
        self.assertEqual(self.client.get("/v1/status",headers=OTHER).json()["golden_records"],0)
    def test_worklist_safety_priority_and_paging(self):
        r=self.client.get("/v1/worklist",params={"care_manager":"Chandra P."},headers=HEAD).json()["data"]
        self.assertTrue(r)
        self.assertTrue(all(not x["do_not_contact"] and x["outreach_consent"]=="granted" and x["enrollment_status"]=="active" for x in r))
        self.assertEqual([m["priority"] for m in r],sorted([m["priority"] for m in r],reverse=True))
        self.assertEqual(self.client.get("/v1/members",params={"page_size":1},headers=HEAD).json()["total"],113)
        self.assertTrue(self.client.get("/v1/members/SYN-M-242777",headers=HEAD).json()["do_not_contact"])
    def test_outreach_persistence_and_replay(self):
        m=self.client.get("/v1/worklist",params={"care_manager":"Chandra P."},headers=HEAD).json()["data"][0]
        body={"event_id":"test-outcome","outcome":"reached","member_key":m["member_key"],"logged_at":"2026-12-15T23:00:00Z"}
        first=self.client.post("/v1/outcomes",headers=HEAD,json=body)
        self.assertEqual(first.status_code,201,first.text)
        self.assertTrue(self.client.post("/v1/outcomes",headers=HEAD,json=body).json()["replayed"])
        self.assertEqual(Store(self.path).status(TENANT)["outreach_count"],1)
        self.assertEqual(self.client.get("/v1/members/"+m["id"],headers=HEAD).json()["last_contact_at"],body["logged_at"])
        self.assertEqual(self.client.get("/v1/members/"+m["id"]+"/outreach",headers=HEAD).json()["data"][0]["event_id"],"test-outcome")
        self.assertEqual(self.client.post("/v1/outcomes",headers=HEAD,json={**body,"member_key":"SYN-M-242777","event_id":"blocked"}).status_code,409)
    def test_search_and_ingest_replay(self):
        results=self.client.post("/v1/members/search",headers=HEAD,json={"query":"SYN-M-960334"}).json()
        self.assertEqual(results["total"],1)
        first_page=json.loads((DATA/"members_page_1.json").read_text())
        r=self.client.post("/v1/ingest",headers=HEAD,json={"documents":[{"kind":"member","document":first_page}]}).json()
        self.assertEqual(r["accepted"],0)
        self.assertEqual(r["replayed"],25)

if __name__=="__main__":unittest.main()
