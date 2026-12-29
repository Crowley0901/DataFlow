"""Generate real authenticated exports from pinned sibling project versions.

All business records and credentials are fictional; the fixtures use isolated
temporary databases. No network service or production environment is involved.
"""
from datetime import datetime, timezone, timedelta
from pathlib import Path
import os
import sys
import tempfile
from fastapi.testclient import TestClient


def load_upstreams():
    for name, env in (("EnterpriseManager","DF_ENTERPRISE_ROOT"),("SmartDesk","DF_SMARTDESK_ROOT")):
        path=Path(os.environ[env]).resolve(strict=True)
        if not path.is_dir():
            raise RuntimeError(f"{name} root must be the checked-out v2 directory.")
        sys.path.insert(0,str(path))


def check(response, status):
    if response.status_code!=status:
        raise AssertionError(f"Expected {status}, received {response.status_code}: {response.text}")
    return response


def enterprise(root):
    from ops.api import create_app
    from ops.db import Database
    from ops.security import hash_password
    db=Database(root/"operations.db")
    db.init()
    password="fictional-integration-password"
    with db.write() as conn:
        conn.execute("INSERT INTO branches(name) VALUES('Central')")
        conn.execute("INSERT INTO users(username,password_hash,role,branch_id) VALUES(?,?,?,?)",
                     ("admin",hash_password(password),"admin",None))
        conn.execute("INSERT INTO products(sku,name,price_cents,reorder_level) VALUES('ONE','Coffee',450,3)")
        conn.execute("INSERT INTO stock VALUES(1,1,5)")
    with TestClient(create_app(db.path),headers={"X-EM-Request":"1"}) as client:
        check(client.post("/api/auth/login",json={"username":"admin","password":password}),200)
        base="/api/branches/1/"
        check(client.post(base+"shift/open",json={"opening_cents":1000}),201)
        sale=check(client.post(base+"sales",json={"reference":"SALE-001","method":"cash","lines":[{"product_id":1,"quantity":2}]}),201).json()
        check(client.post(base+"returns",json={"reference":"RETURN-001","sale_id":sale["id"],"reason":"Fictional return","lines":[{"product_id":1,"quantity":1}]}),201)
        # Freeze event dates after exercising the real write endpoints: the
        # upstream API uses the system UTC clock, which is not injectable.
        with db.write() as conn:
            conn.execute("UPDATE sales SET created_at='2026-01-01T12:00:00+00:00'")
            conn.execute("UPDATE sale_returns SET created_at='2026-01-02T12:00:00+00:00'")
        query={"start":"2026-01-01","end":"2026-01-02"}
        report=check(client.get(base+"report",params=query),200).json()
        content=check(client.get(base+"report.csv",params=query),200).content
    return content, report


def smartdesk(root):
    from desk.api import create_app
    from desk import auth
    now=datetime(2026,1,1,12,tzinfo=timezone.utc)
    app=create_app(root/"desk.db",lambda:now,testing=True)
    with TestClient(app,headers={"X-SmartDesk-Request":"1"}) as client:
        with app.state.desk.connect() as db:
            auth.add_team(db,"support")
            auth.add_team(db,"network")
            db.execute("INSERT INTO accounts(username,password_hash,role,team) VALUES(?,?,?,?)",
                       ("local-admin",auth.hash_password("fictional-integration-password"),"admin","support"))
        check(client.post("/api/auth/login",json={"username":"local-admin","password":"fictional-integration-password"}),200)
        for num, team, impact, title in [(1,"support","organization","Printer offline"),
                                          (2,"network","individual","VPN connection failed")]:
            check(client.post("/api/tickets",json={"client_ref":f"fixture-{num}","title":title,
                  "description":"Fictional incident generated for integration testing.","team":team,"impact":impact}),201)
        first=check(client.get("/api/queue/export.csv"),200).content
        now+=timedelta(minutes=20)
        updated=check(client.get("/api/queue/export.csv"),200).content
        summary=check(client.get("/api/metrics/summary"),200).json()
    return first, updated, summary


if __name__=="__main__":
    load_upstreams()
    with tempfile.TemporaryDirectory() as temp:
        root=Path(temp)
        examples=Path(__file__).resolve().parents[1]/"examples"
        content,_=enterprise(root)
        (examples/"enterprise_operations.csv").write_bytes(content)
        _,content,_=smartdesk(root)
        (examples/"smartdesk_sla.csv").write_bytes(content)
