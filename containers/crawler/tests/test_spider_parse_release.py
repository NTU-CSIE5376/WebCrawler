"""Keep malformed outlinks and parse failures local to one API job item."""
import asyncio
import sys
from pathlib import Path
from unittest.mock import AsyncMock, Mock

import pytest
import tldextract
from scrapy.http import HtmlResponse, Request, TextResponse
from scrapy.linkextractors import LinkExtractor
from scrapy.utils.test import get_crawler

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from crawler.link_extraction import TolerantLinkExtractor  # noqa: E402
from crawler.spiders.spider import HtmlSpider  # noqa: E402

WIKI = "https://zh.wikipedia.org/zh-hk/ZEROBASEONE"
# A full-width bracket passes Scrapy's first urljoin. safe_url_string then
# folds it to "[" in the host, and the second urljoin raises
# "ValueError: Invalid IPv6 URL", the error seen in prod.
BAD_HREF = "http://a［b/"
GOOD_PAGE = (
    '<html><head><title>ZEROBASEONE</title></head><body>'
    '<a href="/zh-hk/Mnet">Mnet</a>'
    '<a href="https://www.youtube.com/watch?v=abc">yt</a>'
    '<a href="https://example.org/x" rel="nofollow">nf</a>'
    '<area href="/zh-hk/Area">'
    "{extra}"
    '<a href="/zh-hk/%E9%9F%93%E5%9C%8B">韓國</a>'
    "</body></html>"
)


def page(extra="", url=WIKI, domain_id=1944, content_type="text/html; charset=utf-8"):
    body = GOOD_PAGE.format(extra=extra).encode("utf-8")
    request = Request(url, meta={"_track_domain_id": domain_id})
    return HtmlResponse(url, body=body, headers={"Content-Type": content_type}, request=request)


@pytest.fixture
def spider(tmp_path, monkeypatch):
    monkeypatch.setattr(tldextract, "extract", tldextract.TLDExtract(suffix_list_urls=(), cache_dir=None))
    monkeypatch.chdir(Path(__file__).resolve().parents[1])
    crawler = get_crawler(HtmlSpider, {
        "PARSER_PROCESSES": 0,
        "MANUAL_BULK_CRAWL_QUEUE_DIR": str(tmp_path / "manual"),
    })
    spider = HtmlSpider.from_crawler(crawler, crawler_id=0)
    crawler.engine = Mock()
    crawler.engine.downloader.slots = {}
    spider.crawler = crawler

    return spider


def test_plain_scrapy_extractor_raises_on_the_bad_href():
    # Guards the premise. If a Scrapy upgrade fixes this, the fallback below
    # simply stops being used.
    with pytest.raises(ValueError, match="Invalid IPv6 URL"):
        LinkExtractor(canonicalize=True).extract_links(page(f'<a href="{BAD_HREF}">bad</a>'))


def test_tolerant_extractor_matches_scrapy_on_ordinary_pages():
    # url_state keys come from these URLs, so clean pages must not change.
    response = page()
    plain = LinkExtractor(canonicalize=True).extract_links(response)
    tolerant = TolerantLinkExtractor(canonicalize=True).extract_links(response)
    assert tolerant == plain
    assert len(plain) == 5


def test_tolerant_extractor_drops_only_the_bad_href():
    expected = LinkExtractor(canonicalize=True).extract_links(page())
    got = TolerantLinkExtractor(canonicalize=True).extract_links(
        page(f'<a href="{BAD_HREF}">bad</a><a href="//［x/">bad2</a>')
    )
    assert got == expected


def test_bad_href_keeps_the_page(spider):
    (item,) = asyncio.run(spider.parse(page(f'<a href="{BAD_HREF}">bad</a>')))

    assert item["fail_reason"] is None
    assert item["title"] == "ZEROBASEONE"
    assert [o["url"] for o in item["outlinks"]] == [
        "https://zh.wikipedia.org/zh-hk/Mnet",
        "https://www.youtube.com/watch?v=abc",
        "https://zh.wikipedia.org/zh-hk/Area",
        "https://zh.wikipedia.org/zh-hk/%E9%9F%93%E5%9C%8B",
    ]


def test_parse_exception_yields_a_failure_item(spider):
    spider.html_parser_pool.parse = AsyncMock(side_effect=RuntimeError("boom"))

    (item,) = asyncio.run(spider.parse(page()))

    assert item["fail_reason"] == "ParseError RuntimeError"
    assert item["url"] == WIKI
    assert item["domain"] == "wikipedia.org"
    assert item["content"] is None and item["outlinks"] == []


@pytest.mark.parametrize("response_kind", ["html", "non_html", "error"])
def test_each_response_yields_one_item(spider, response_kind):
    if response_kind == "error":
        spider.html_parser_pool.parse = AsyncMock(side_effect=ValueError("Invalid IPv6 URL"))
    content_type = "application/pdf" if response_kind == "non_html" else "text/html; charset=utf-8"
    response = page(content_type=content_type)
    if response_kind == "non_html":
        response = TextResponse(WIKI, body=b"%PDF", headers={"Content-Type": content_type},
                                request=response.request)

    items = asyncio.run(spider.parse(response))

    assert len(items) == 1
