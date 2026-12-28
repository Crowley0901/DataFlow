"""A real headless browser against a temporary local workbench."""
import os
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
        page.get_by_role("button",name="Run pipeline").click()
        expect(page.locator("#gate")).to_have_text("Gate passed")
        if os.environ.get("DF_SCREENSHOTS"):
            out=Path(os.environ["DF_SCREENSHOTS"]);out.mkdir(parents=True,exist_ok=True)
            page.screenshot(path=str(out/"mobile.png"),full_page=True)
