from __future__ import annotations

import logging
import unittest

from app.logging_config import RedactOfferLinkAccessFilter, configure_logging


class AccessLogRedactionTest(unittest.TestCase):
    def test_access_log_redacts_offer_link_token(self):
        record = logging.LogRecord(
            "uvicorn.access",
            logging.INFO,
            "",
            0,
            '%s - "%s %s HTTP/%s" %d',
            ("127.0.0.1:1234", "GET", "/v1/offer-links/secret-token?x=1", "1.1", 302),
            None,
        )
        self.assertTrue(RedactOfferLinkAccessFilter().filter(record))
        rendered = record.getMessage()
        self.assertNotIn("secret-token", rendered)
        self.assertIn("/v1/offer-links/<redacted>?x=1", rendered)

    def test_confirm_path_redacts_only_token_segment(self):
        record = logging.LogRecord(
            "uvicorn.access",
            logging.INFO,
            "",
            0,
            '%s - "%s %s HTTP/%s" %d',
            ("127.0.0.1:1234", "POST", "/v1/offer-links/secret-token/confirm", "1.1", 200),
            None,
        )
        RedactOfferLinkAccessFilter().filter(record)
        rendered = record.getMessage()
        self.assertNotIn("secret-token", rendered)
        self.assertIn("/v1/offer-links/<redacted>/confirm", rendered)

    def test_configure_logging_installs_filter_once(self):
        configure_logging()
        configure_logging()
        filters = [
            item
            for item in logging.getLogger("uvicorn.access").filters
            if isinstance(item, RedactOfferLinkAccessFilter)
        ]
        self.assertEqual(len(filters), 1)


if __name__ == "__main__":
    unittest.main()
