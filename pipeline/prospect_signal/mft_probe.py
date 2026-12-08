"""Probe: can an automated browser download a file from the RRC file portal?

Earlier versions fetched the portal page with a plain HTTP request and saved
an HTML page as if it were the data. This drives a real browser instead, tries
the ways the portal offers a download, and writes a short report. It uses the
small "Oil & Gas Field Names and Numbers" file so a test costs seconds.

Usage: python -m prospect_signal.mft_probe <link-id> <output-dir>
"""

import json
import os
import sys
import zipfile

from playwright.sync_api import TimeoutError as PlaywrightTimeout
from playwright.sync_api import sync_playwright

BASE = "https://mft.rrc.texas.gov/link/"


def describe_file(path: str) -> dict:
    info = {"bytes": os.path.getsize(path)}
    with open(path, "rb") as handle:
        head = handle.read(512)
    info["looks_like_html"] = b"<html" in head.lower() or b"<!doctype" in head.lower()
    info["is_zip"] = zipfile.is_zipfile(path)
    if info["is_zip"]:
        with zipfile.ZipFile(path) as archive:
            info["zip_members"] = [
                {"name": m.filename, "bytes": m.file_size}
                for m in archive.infolist()[:20]
            ]
            info["zip_ok"] = archive.testzip() is None
    else:
        info["first_line"] = head.split(b"\n")[0][:200].decode("latin-1")
    return info


def probe(link_id: str, out_dir: str) -> dict:
    os.makedirs(out_dir, exist_ok=True)
    report = {"link": link_id, "attempts": []}
    with sync_playwright() as pw:
        browser = pw.chromium.launch()
        context = browser.new_context(accept_downloads=True)
        page = context.new_page()
        try:
            response = page.goto(BASE + link_id, wait_until="networkidle", timeout=90000)
            report["status"] = response.status if response else None
        except Exception as error:  # report, do not hide
            report["error"] = f"navigation failed: {error}"
            browser.close()
            return report
        report["title"] = page.title()
        report["url"] = page.url
        report["links"] = [
            t.strip() for t in page.locator("a").all_inner_texts() if t.strip()
        ][:40]
        report["buttons"] = [
            t.strip()
            for t in page.locator("button, input[type=submit]").all_inner_texts()
            if t.strip()
        ][:20]
        report["checkboxes"] = page.locator(
            "div.ui-chkbox-box, input[type=checkbox]"
        ).count()
        report["rows"] = [
            " | ".join(r.split())
            for r in page.locator("tr").all_inner_texts()
            if r.strip()
        ][:25]
        with open(os.path.join(out_dir, "page.html"), "w") as handle:
            handle.write(page.content())

        def attempt(name, action):
            entry = {"strategy": name}
            try:
                with page.expect_download(timeout=120000) as pending:
                    action()
                download = pending.value
                target = os.path.join(out_dir, download.suggested_filename)
                download.save_as(target)
                entry["file"] = download.suggested_filename
                entry.update(describe_file(target))
                entry["ok"] = entry["bytes"] > 0 and not entry["looks_like_html"]
            except PlaywrightTimeout:
                entry["ok"] = False
                entry["error"] = "no download started"
            except Exception as error:
                entry["ok"] = False
                entry["error"] = str(error)[:300]
            report["attempts"].append(entry)
            return entry["ok"]

        file_links = page.locator("a").filter(has_text=".")
        done = False
        if file_links.count():
            done = attempt("click file name", lambda: file_links.first.click())
        if not done and report["checkboxes"]:
            def select_all_then_download():
                page.locator("div.ui-chkbox-box, input[type=checkbox]").first.click()
                page.wait_for_timeout(1500)
                page.get_by_text("Download", exact=False).first.click()
            done = attempt("select then Download button", select_all_then_download)
        report["success"] = done
        browser.close()
    return report


def main() -> int:
    link_id, out_dir = sys.argv[1], sys.argv[2]
    report = probe(link_id, out_dir)
    with open(os.path.join(out_dir, "report.json"), "w") as handle:
        json.dump(report, handle, indent=2)
    print(json.dumps(report, indent=2))
    return 0 if report.get("success") else 1


if __name__ == "__main__":
    sys.exit(main())
