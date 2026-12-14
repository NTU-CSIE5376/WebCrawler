"""Link extraction that drops a bad href instead of failing the whole page."""
from __future__ import annotations

import copy
import logging
from urllib.parse import urljoin

from parsel import Selector
from scrapy.linkextractors import LinkExtractor
from w3lib.html import strip_html5_whitespace
from w3lib.url import safe_url_string

logger = logging.getLogger(__name__)


class TolerantLinkExtractor(LinkExtractor):
    """A Scrapy LinkExtractor that skips hrefs Scrapy cannot resolve.

    Scrapy already skips most bogus hrefs, but not all of them. Its final
    ``urljoin(response_url, url)`` is not guarded. An href such as
    ``http://a［b/`` passes the first urljoin. Then ``safe_url_string``
    folds the full-width bracket to ``[`` in the host, and the second urljoin
    raises ``ValueError: Invalid IPv6 URL``. One such link costs the page all
    of its outlinks (and, before this module, leaked the spider's per-domain
    pending count).

    Only that error path is new. On ValueError we copy the document, remove
    the hrefs that fail Scrapy's own steps, and run Scrapy's extraction again.
    Every link Scrapy accepts comes out exactly as before, so url_state keys
    do not change.
    """

    def _extract_links(self, selector, response_url, response_encoding, base_url):
        try:
            return super()._extract_links(selector, response_url, response_encoding, base_url)
        except ValueError:
            pass
        root = copy.deepcopy(selector.root)
        dropped = 0
        for el, attr, value in list(self.link_extractor._iter_links(root)):
            if not self._resolves(value, response_url, response_encoding, base_url):
                del el.attrib[attr]
                dropped += 1
        logger.warning(
            "link_extract.bad_href_dropped",
            extra={
                "event": "link_extract.bad_href_dropped",
                "url": response_url,
                "dropped": dropped,
            },
        )
        selector_type = getattr(selector, "type", None) or "html"
        return super()._extract_links(
            Selector(root=root, type=selector_type), response_url, response_encoding, base_url
        )

    def _resolves(self, value, response_url, response_encoding, base_url) -> bool:
        # The same steps as LxmlParserLinkExtractor._extract_links (Scrapy 2.19).
        lx = self.link_extractor
        try:
            if lx.strip:
                value = strip_html5_whitespace(value)
            url = lx.process_attr(urljoin(base_url, value))
            if url is None:
                return True
            urljoin(response_url, safe_url_string(url, encoding=response_encoding))
        except ValueError:
            return False
        return True
