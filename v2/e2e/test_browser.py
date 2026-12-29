"""A real headless browser against a temporary local workbench."""
import os
import json
import socket
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

import httpx
from playwright.sync_api import sync_playwright, expect

class BrowserTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp=tempfile.TemporaryDirectory()
        cls.addClassCleanup(cls.tmp.cleanup)
        with socket.socket() as sock:
            sock.bind(("127.0.0.1",0))
            port=sock.getsockname()[1]
        cls.url=f"http://127.0.0.1:{port}"
        cls.server=subprocess.Popen([sys.executable,"-m","uvicorn","flow.web:create_app","--factory","--host","127.0.0.1","--port",str(port)],
              env={**os.environ,"DF_WORKSPACE":cls.tmp.name},stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
        cls.addClassCleanup(cls.stop_server)
        for _ in range(80):
            try:
                if httpx.get(cls.url,timeout=1,trust_env=False).status_code==200:break
            except httpx.HTTPError:pass
            time.sleep(.1)
        else:raise RuntimeError("Workbench did not start")
        cls.pw=sync_playwright().start()
        cls.addClassCleanup(cls.pw.stop)
        options={"headless":True}
        if os.environ.get("CHROMIUM_PATH"):options["executable_path"]=os.environ["CHROMIUM_PATH"]
        cls.browser=cls.pw.chromium.launch(**options)
        cls.addClassCleanup(cls.browser.close)

    @classmethod
    def stop_server(cls):
        cls.server.terminate()
        try:cls.server.wait(timeout=5)
        except subprocess.TimeoutExpired:
            cls.server.kill()
            cls.server.wait()

    def test_01_pipeline_review_and_compare(self):
        page=self.browser.new_page(viewport={"width":1440,"height":1000})
        self.addCleanup(page.close)
        errors=[]
        page.on("pageerror",lambda exc:errors.append(str(exc)))
        page.goto(self.url)
        expect(page.locator("#source")).to_have_value("sales_dirty.csv")
        page.get_by_role("button",name="Validate contract").click()
        expect(page.locator("#editorStatus")).to_contain_text("Valid contract")
        page.get_by_role("button",name="Run pipeline").click()
        expect(page.locator("#gate")).to_have_text("Gate passed")
        expect(page.locator("#history tr")).to_have_count(1)
        page.get_by_role("button",name="Verify & view").first.click()
        expect(page.locator("#integrity")).to_contain_text("integrity verified")
        if os.environ.get("DF_SCREENSHOTS"):
            out=Path(os.environ["DF_SCREENSHOTS"]);out.mkdir(parents=True,exist_ok=True)
            page.screenshot(path=str(out/"workbench.png"),full_page=True)
        import json
        contract=json.loads(page.locator("#definition").input_value())
        contract["gate"]["max_rejected_fraction"]="0"
        page.locator("#definition").fill(json.dumps(contract,indent=2))
        page.get_by_role("button",name="Run pipeline").click()
        expect(page.locator("#gate")).to_have_text("Gate failed")
        expect(page.locator("#history tr")).to_have_count(2)
        # History newest first; baseline is oldest.
        vals=page.locator("#after option").evaluate_all("(opts)=>opts.map(o=>o.value)")
        page.locator("#before").select_option(vals[1])
        page.locator("#after").select_option(vals[0])
        page.get_by_role("button",name="Compare verified runs").click()
        expect(page.locator("#comparison")).to_contain_text("pass → fail")
        self.assertFalse(errors)
        if os.environ.get("DF_SCREENSHOTS"):
            out=Path(os.environ["DF_SCREENSHOTS"]);out.mkdir(parents=True,exist_ok=True)
            page.screenshot(path=str(out/"comparison.png"),full_page=True)

    def test_02_mobile_layout_and_keyboard_labels(self):
        page=self.browser.new_page(viewport={"width":390,"height":844},is_mobile=True,has_touch=True)
        self.addCleanup(page.close)
        page.goto(self.url)
        expect(page.get_by_label("Source file")).to_have_value("sales_dirty.csv")
        self.assertTrue(page.get_by_label("Definition").is_visible())
        self.assertLessEqual(page.evaluate("document.documentElement.scrollWidth"),390)
        page.get_by_role("button",name="Visual editor").click()
        expect(page.locator("#builder")).to_be_visible()
        expect(page.get_by_label("Pipeline name")).to_have_value("sales-data-contract")
        self.assertLessEqual(page.locator("#builder").evaluate("(el)=>el.scrollWidth"),390)
        if os.environ.get("DF_SCREENSHOTS"):
            out=Path(os.environ["DF_SCREENSHOTS"]);out.mkdir(parents=True,exist_ok=True)
            page.locator("#builder").screenshot(path=str(out/"mobile-editor.png"))
        page.get_by_role("button",name="Cancel",exact=True).click()
        page.get_by_role("button",name="Run pipeline").click()
        expect(page.locator("#gate")).to_have_text("Gate passed")
        if os.environ.get("DF_SCREENSHOTS"):
            out=Path(os.environ["DF_SCREENSHOTS"]);out.mkdir(parents=True,exist_ok=True)
            page.screenshot(path=str(out/"mobile.png"),full_page=True)


    def test_03_visual_editor_roundtrip_and_run(self):
        page=self.browser.new_page(viewport={"width":1440,"height":1000});self.addCleanup(page.close)
        errors=[];page.on("pageerror",lambda exc:errors.append(str(exc)))
        page.goto(self.url);expect(page.locator("#source")).to_have_value("sales_dirty.csv")
        original=page.locator("#definition").input_value()
        page.get_by_role("button",name="Visual editor").click()
        expect(page.locator("#builder")).to_be_visible()
        page.get_by_label("Pipeline name").fill("discarded-change")
        page.get_by_role("button",name="Cancel",exact=True).click()
        expect(page.locator("#definition")).to_have_value(original)
        page.get_by_role("button",name="Visual editor").click()
        expect(page.locator("#builder")).to_be_visible()
        page.get_by_label("Transform type").select_option("rename")
        page.get_by_role("button",name="Add transform",exact=True).click()
        card=page.locator("#builder-transforms .builder-card").last
        card.get_by_label("Original column 1").fill("order_id")
        card.get_by_label("New column 1").fill("order_id_copy")
        page.get_by_role("button",name="Move transform 5 up").click()
        expect(page.locator("#builder-transforms .builder-card").nth(3)).to_contain_text("Rename columns")
        page.get_by_role("button",name="Remove transform 4").click()
        page.get_by_label("Rule type").select_option("range")
        page.get_by_role("button",name="Add rule",exact=True).click()
        last=page.locator("#builder-rules .builder-card").last
        last.get_by_label("Column",exact=True).fill("amount")
        last.get_by_label("Minimum (optional)",exact=True).fill("0.000000000000000000001")
        page.get_by_label("Maximum rejected fraction (0–1)").fill("2")
        page.get_by_role("button",name="Validate & apply draft").click()
        expect(page.locator("#builder-status")).to_contain_text("less than or equal to 1")
        expect(page.locator("#definition")).to_have_value(original)
        page.get_by_label("Maximum rejected fraction (0–1)").fill("0")
        expect(page.locator("#builder-status")).to_have_text("Draft changed. Validate again.")
        if os.environ.get("DF_SCREENSHOTS"):
            out=Path(os.environ["DF_SCREENSHOTS"]);out.mkdir(parents=True,exist_ok=True)
            page.locator("#builder").screenshot(path=str(out/"visual-editor.png"))
        page.get_by_role("button",name="Validate & apply draft").click()
        expect(page.locator("#builder")).to_be_hidden()
        d=json.loads(page.locator("#definition").input_value())
        self.assertEqual(len(d["transforms"]),4)
        self.assertEqual(len(d["rules"]),8)
        self.assertEqual(d["rules"][-1]["minimum"],"1E-21")
        page.get_by_role("button",name="Run pipeline").click()
        expect(page.locator("#gate")).to_have_text("Gate failed")
        self.assertFalse(errors)

    def test_04_schedule_controls(self):
        page=self.browser.new_page(viewport={"width":1440,"height":1000});self.addCleanup(page.close)
        page.goto(self.url);expect(page.locator("#source")).to_have_value("sales_dirty.csv")
        page.get_by_label("Schedule name").fill("browser-daily")
        page.get_by_label("First due").fill("2020-01-01T00:00:00Z")
        page.get_by_role("button",name="Save schedule").click()
        expect(page.locator("#schedule-status")).to_contain_text("Schedule saved")
        page.get_by_role("button",name="Pause",exact=True).click()
        expect(page.locator("#schedules")).to_contain_text("Paused")
        page.get_by_role("button",name="Resume",exact=True).click()
        expect(page.locator("#schedules")).to_contain_text("Enabled")
        page.get_by_role("button",name="Run due schedules").click()
        expect(page.locator("#schedule-status")).to_contain_text("browser-daily: passed")
        expect(page.locator("#schedule-history")).to_contain_text("passed")
        if os.environ.get("DF_SCREENSHOTS"):
            out=Path(os.environ["DF_SCREENSHOTS"]);out.mkdir(parents=True,exist_ok=True)
            page.locator("#schedule-form").screenshot(path=str(out/"schedule-form.png"))

    def test_05_verified_publication(self):
        page=self.browser.new_page(viewport={"width":1440,"height":1000});self.addCleanup(page.close)
        errors=[];page.on("pageerror",lambda exc:errors.append(str(exc)))
        page.goto(self.url);expect(page.locator("#source")).to_have_value("sales_dirty.csv")
        page.get_by_role("button",name="Run pipeline").click()
        expect(page.locator("#gate")).to_have_text("Gate passed")
        expect(page.locator("#publish-submit")).to_be_enabled()
        page.get_by_label("Target name").fill("browser_sales")
        self.assertGreaterEqual(page.get_by_label("Target name").bounding_box()["height"],44)
        page.get_by_label("Publication mode").select_option("merge")
        page.get_by_label("order_id",exact=True).check()
        page.get_by_role("button",name="Publish verified run").click()
        expect(page.locator("#publish-status")).to_have_text("Published: 10 inserted, 0 updated.")
        expect(page.locator("#publish-summary")).to_contain_text("10 current records")
        expect(page.locator("#publish-history")).to_contain_text("10")
        page.get_by_role("button",name="Publish verified run").click()
        expect(page.locator("#publish-status")).to_have_text("Already published — no changes.")
        self.assertEqual(page.locator("#publish-history tr").count(),1)
        if os.environ.get("DF_SCREENSHOTS"):
            out=Path(os.environ["DF_SCREENSHOTS"]);out.mkdir(parents=True,exist_ok=True)
            page.locator("section[aria-labelledby=publishTitle]").screenshot(path=str(out/"publication.png"))
        self.assertFalse(errors)

    def test_06_interoperability_presets_and_schema_editor(self):
        page=self.browser.new_page(viewport={"width":1440,"height":1000})
        self.addCleanup(page.close)
        errors=[];page.on("pageerror",lambda exc:errors.append(str(exc)))
        page.goto(self.url)
        expect(page.locator("#source")).to_have_value("sales_dirty.csv")
        page.get_by_label("Example contract").select_option("2")
        page.get_by_role("button",name="Load example").click()
        expect(page.locator("#source")).to_have_value("smartdesk_sla.csv")
        page.get_by_role("button",name="Visual editor").click()
        expect(page.get_by_label("Exact source schema")).to_have_value("enabled")
        expect(page.get_by_label("Expected source column 1",exact=True)).to_have_value("id")
        expect(page.get_by_label("Expected source column 20",exact=True)).to_have_value("snapshot_utc")
        page.get_by_role("button",name="Validate & apply draft").click()
        expect(page.locator("#builder")).to_be_hidden()
        contract=json.loads(page.locator("#definition").input_value())
        self.assertEqual(len(contract["source"]["columns"]),20)
        self.assertTrue(any(r.get("data_type")=="datetime_iso" for r in contract["rules"]))
        page.get_by_role("button",name="Run pipeline").click()
        expect(page.locator("#gate")).to_have_text("Gate passed")
        expect(page.locator("#metrics")).to_contain_text("2")
        if os.environ.get("DF_SCREENSHOTS"):
            out=Path(os.environ["DF_SCREENSHOTS"]);out.mkdir(parents=True,exist_ok=True)
            page.screenshot(path=str(out/"interoperability.png"),full_page=True)
        page.get_by_label("Example contract").select_option("1")
        page.get_by_role("button",name="Load example").click()
        expect(page.locator("#source")).to_have_value("enterprise_operations.csv")
        page.get_by_role("button",name="Run pipeline").click()
        expect(page.locator("#gate")).to_have_text("Gate passed")
        expect(page.locator("#metrics")).to_contain_text("15")
        self.assertFalse(errors)

    def test_07_operational_dashboard_and_mobile_layout(self):
        page=self.browser.new_page(viewport={"width":1440,"height":1000})
        self.addCleanup(page.close)
        errors=[];page.on("pageerror",lambda exc:errors.append(str(exc)))
        page.goto(self.url)
        expect(page.locator("#source")).to_have_value("sales_dirty.csv")
        headers={"X-DataFlow-Local":"1"}
        examples=Path(__file__).resolve().parents[1]/"examples"
        selections={}
        for name,kind,target,mode,keys in (
            ("enterprise_operations","operations","analytics_ops","append",[]),
            ("smartdesk_sla","incidents","analytics_tickets","merge",["id"]),
        ):
            created=page.request.post(self.url+"/api/run",headers=headers,data={"definition":(examples/(name+"_pipeline.json")).read_text(),"source":name+".csv"})
            self.assertEqual(created.status,201,created.text())
            ident=created.json()["run_id"]
            pub=page.request.post(self.url+"/api/publications",headers=headers,data={"run_id":ident,"target":target,"mode":mode,"keys":keys})
            self.assertEqual(pub.status,201,pub.text())
            selections[kind]=target+":"+ident
        page.get_by_role("button",name="Refresh analytics").click()
        for kind in selections:
            expect(page.locator("#"+kind+"-publication")).to_be_enabled()
            page.locator("#"+kind+"-publication").select_option(selections[kind])
        page.get_by_role("button",name="Review operations").click()
        page.get_by_role("button",name="Review incidents").click()
        expect(page.locator("#operations-status")).to_contain_text("Verified snapshot")
        expect(page.locator("#operations-results")).to_contain_text("4.50")
        expect(page.locator("#operations-results")).to_contain_text("−4.50")
        expect(page.locator("#incidents-status")).to_contain_text("Verified snapshot")
        expect(page.locator("#incidents-results")).to_contain_text("Response breached")
        expect(page.locator("#incidents-results .metric").filter(has_text="Response breached")).to_contain_text("1")
        if os.environ.get("DF_SCREENSHOTS"):
            out=Path(os.environ["DF_SCREENSHOTS"]);out.mkdir(parents=True,exist_ok=True)
            page.locator("#analytics").screenshot(path=str(out/"operational-analytics.png"))
        page.set_viewport_size({"width":390,"height":844})
        self.assertLessEqual(page.evaluate("document.documentElement.scrollWidth"),390)
        page.get_by_role("button",name="Refresh analytics").click()
        expect(page.locator("#operations-results")).to_be_empty()
        expect(page.locator("#incidents-results")).to_be_empty()
        self.assertFalse(errors)
