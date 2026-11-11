"""The Content-Type check must not fail on header bytes that are not UTF-8.

Regression for 12/14: download links such as
voute.bape.gouv.qc.ca/dl?id=... and hokkaidokeiba.net/racedata/m-download.php
send a file name in Content-Type as latin-1 or Shift-JIS bytes. The strict
UTF-8 decode raised UnicodeDecodeError, so each response became a
"ParseError UnicodeDecodeError" item and an ERROR parse.failed log instead of a
plain "NonHTML content-type" item. HTTP header values are not UTF-8 (RFC 9110
treats non-ASCII bytes as opaque), so they are decoded as latin-1.
"""
import asyncio
import sys
from pathlib import Path
from unittest.mock import Mock

import pytest
from scrapy.http import HtmlResponse, Request, Response
from scrapy.utils.test import get_crawler

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from crawler.spiders.spider import HtmlSpider  # noqa: E402

URL = "https://files.example.org/dl?id=00000737644"
HTML = b"<html><head><title>T</title></head><body><a href='/next'>n</a></body></html>"

# Header values with bytes that are not valid UTF-8, shaped like the prod cases.
LATIN1_CSV = 'text/csv; name="rapport-été.csv"'.encode("latin-1")
SHIFT_JIS_TXT = 'application/octet-stream; name="成績_20260806.txt"'.encode("shift_jis")
LATIN1_HTML = 'text/html; charset=iso-8859-1; title="café"'.encode("latin-1")


@pytest.fixture
def spider(tmp_path, monkeypatch):
    monkeypatch.chdir(Path(__file__).resolve().parents[1])
    crawler = get_crawler(HtmlSpider, {
        "PARSER_PROCESSES": 0,
        "URL_QUEUE_TEMPLATE": str(tmp_path / "url_queue" / "crawler_{id:02d}"),
        "MANUAL_BULK_CRAWL_QUEUE_DIR": str(tmp_path / "manual"),
    })
    spider = HtmlSpider.from_crawler(crawler, crawler_id=0)
    crawler.engine = Mock()
    crawler.engine.downloader.slots = {}
    spider.crawler = crawler
    spider._domain_pending = {7: 1}
    spider._pending_requests = 1
    return spider


def response(content_type, body=b"\x00binary", cls=Response):
    headers = {} if content_type is None else {"Content-Type": content_type}
    request = Request(URL, meta={"_track_domain_id": 7})
    return cls(URL, body=body, headers=headers, request=request)


def test_premise_strict_utf8_decode_fails_on_these_headers():
    for value in (LATIN1_CSV, SHIFT_JIS_TXT, LATIN1_HTML):
        with pytest.raises(UnicodeDecodeError):
            value.decode()


@pytest.mark.parametrize("content_type", [LATIN1_CSV, SHIFT_JIS_TXT], ids=["latin1", "shift_jis"])
def test_non_utf8_non_html_header_is_a_plain_non_html_failure(spider, content_type):
    (item,) = asyncio.run(spider.parse(response(content_type)))

    assert item["fail_reason"] == "NonHTML content-type"
    assert spider._domain_pending == {}
    assert spider._pending_requests == 0


def test_non_utf8_bytes_in_an_html_header_still_parse_as_html(spider):
    (item,) = asyncio.run(spider.parse(response(LATIN1_HTML, body=HTML, cls=HtmlResponse)))

    assert item["fail_reason"] is None
    assert item["title"] == "T"
    assert [o["url"] for o in item["outlinks"]] == ["https://files.example.org/next"]


@pytest.mark.parametrize("content_type, fail_reason", [
    ("text/html; charset=utf-8", None),
    ("TEXT/HTML", None),
    ("application/xhtml+xml", None),
    ("application/pdf", "NonHTML content-type"),
    (None, "NonHTML content-type"),
])
def test_ascii_headers_classify_as_before(spider, content_type, fail_reason):
    cls = HtmlResponse if fail_reason is None else Response
    body = HTML if fail_reason is None else b"%PDF"

    (item,) = asyncio.run(spider.parse(response(content_type, body=body, cls=cls)))

    assert item["fail_reason"] == fail_reason
