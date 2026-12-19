"""parse() must release its domain exactly once, even when parsing fails.

Regression for 12/13: a zh.wikipedia page with an href that Scrapy's
LinkExtractor cannot resolve raised ValueError inside parse(). The domain was
never released, so _domain_pending kept it forever and its later queue files
were never loaded.
"""
import asyncio
import json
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
    queue_dir = tmp_path / "url_queue" / "crawler_00"
    queue_dir.mkdir(parents=True)
    crawler = get_crawler(HtmlSpider, {
        "PARSER_PROCESSES": 0,
        "URL_QUEUE_TEMPLATE": str(tmp_path / "url_queue" / "crawler_{id:02d}"),
        "MANUAL_BULK_CRAWL_QUEUE_DIR": str(tmp_path / "manual"),
    })
    spider = HtmlSpider.from_crawler(crawler, crawler_id=0)
    crawler.engine = Mock()
    crawler.engine.downloader.slots = {}
    spider.crawler = crawler

    def enqueue(domain_id, urls):
        (queue_dir / f"domain_{domain_id:06d}.json").write_text(json.dumps({"urls": urls}))

    return spider, enqueue


def scheduled_urls(spider):
    return [c.args[0].url for c in spider.crawler.engine.crawl.call_args_list]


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


def test_bad_href_keeps_the_page_and_releases_the_domain(spider):
    # The 12/13 sequence: one wiki file is pending, a page with a bad href is
    # parsed, and the next wiki file must still be loaded.
    spider, enqueue = spider
    enqueue(1944, [WIKI])
    spider._periodic_top_up()
    assert spider._domain_pending == {1944: 1}
    enqueue(1944, ["https://zh.wikipedia.org/zh-hk/Next"])

    (item,) = asyncio.run(spider.parse(page(f'<a href="{BAD_HREF}">bad</a>')))

    assert item["fail_reason"] is None
    assert item["title"] == "ZEROBASEONE"
    assert [o["url"] for o in item["outlinks"]] == [
        "https://zh.wikipedia.org/zh-hk/Mnet",
        "https://www.youtube.com/watch?v=abc",
        "https://zh.wikipedia.org/zh-hk/Area",
        "https://zh.wikipedia.org/zh-hk/%E9%9F%93%E5%9C%8B",
    ]
    assert scheduled_urls(spider)[-1] == "https://zh.wikipedia.org/zh-hk/Next"
    assert spider._domain_pending == {1944: 1}
    assert spider._pending_requests == 1


def test_any_parse_exception_yields_a_failure_item_and_releases(spider):
    spider, enqueue = spider
    spider._domain_pending = {1944: 1}
    spider._pending_requests = 1
    enqueue(1944, ["https://zh.wikipedia.org/zh-hk/Next"])
    spider.html_parser_pool.parse = AsyncMock(side_effect=RuntimeError("boom"))

    (item,) = asyncio.run(spider.parse(page()))

    assert item["fail_reason"] == "ParseError RuntimeError"
    assert item["url"] == WIKI
    assert item["domain"] == "wikipedia.org"
    assert item["content"] is None and item["outlinks"] == []
    assert scheduled_urls(spider) == ["https://zh.wikipedia.org/zh-hk/Next"]
    assert spider._domain_pending == {1944: 1}


@pytest.mark.parametrize("response_kind", ["html", "non_html", "error"])
def test_each_response_releases_exactly_once(spider, response_kind):
    spider, _ = spider
    spider._domain_pending = {1944: 3}
    spider._pending_requests = 3
    if response_kind == "error":
        spider.html_parser_pool.parse = AsyncMock(side_effect=ValueError("Invalid IPv6 URL"))
    content_type = "application/pdf" if response_kind == "non_html" else "text/html; charset=utf-8"
    response = page(content_type=content_type)
    if response_kind == "non_html":
        response = TextResponse(WIKI, body=b"%PDF", headers={"Content-Type": content_type},
                                request=response.request)

    items = asyncio.run(spider.parse(response))

    assert len(items) == 1
    assert spider._domain_pending == {1944: 2}
    assert spider._pending_requests == 2
