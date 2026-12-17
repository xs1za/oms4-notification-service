from __future__ import annotations

import sys
import types
import unittest
from datetime import timedelta
from pathlib import Path
from unittest import mock
from urllib.parse import parse_qs, urlsplit

from fastapi import HTTPException

sys.path.insert(0, str(Path(__file__).parent))

from _offer_support import (  # noqa: E402
    cleanup_person,
    insert_binding,
    migrate_all,
    new_person_id,
    response_event,
    seed_offer_notification,
    utcnow,
)
from app import offer_links  # noqa: E402
from app.channel_storage import sha256_hex  # noqa: E402
from app.offer_delivery import (  # noqa: E402
    OfferDeliveryStorage,
    encrypt_offer_url,
)
from app.offer_links import (  # noqa: E402
    OfferLinkNotFound,
    OfferLinkRateLimited,
    OfferLinkService,
    append_track_parameter,
    normalize_ip,
)
from app.reconciler import OfferDeliveryReconciler  # noqa: E402
from app.settings import settings  # noqa: E402


class OfferLinksUnitTest(unittest.TestCase):
    def test_append_track_preserves_existing_query(self):
        url = append_track_parameter(
            "https://api.oms.test/v1/shift-offers/raw?keep=1&multi=a&multi=b#frag",
            "track-token",
        )
        parts = urlsplit(url)
        self.assertEqual(parts.scheme, "https")
        self.assertEqual(parts.netloc, "api.oms.test")
        self.assertEqual(parts.path, "/v1/shift-offers/raw")
        self.assertEqual(parts.fragment, "frag")
        query = parse_qs(parts.query)
        self.assertEqual(query["keep"], ["1"])
        self.assertEqual(query["multi"], ["a", "b"])
        self.assertEqual(query["track"], ["track-token"])

    def test_normalize_ip(self):
        self.assertEqual(normalize_ip(" 2001:0db8::1 "), "2001:db8::1")
        self.assertEqual(normalize_ip("127.0.0.1"), "127.0.0.1")
        self.assertEqual(normalize_ip(None), "unknown")


class OfferLinksIntegrationTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        try:
            migrate_all()
        except Exception as exc:  # noqa: BLE001
            raise unittest.SkipTest(f"PostgreSQL is unavailable: {exc}") from exc
        cls.storage = OfferDeliveryStorage()
        cls.service = OfferLinkService(storage=cls.storage)

    def setUp(self):
        self.person_id = new_person_id()
        self.offer_ids: list[str] = []
        self.ips: list[str] = []
        with self.storage.connection() as connection:
            insert_binding(connection, self.person_id, "email")
            insert_binding(connection, self.person_id, "telegram")

    def tearDown(self):
        cleanup_person(self.person_id, offer_ids=self.offer_ids)
        if self.ips:
            with self.storage.connection() as connection:
                hashes = [sha256_hex(normalize_ip(ip)) for ip in self.ips]
                connection.execute(
                    "DELETE FROM offer_link_rate_limits WHERE dimension = 'ip' AND key_hash = ANY(%s)",
                    (hashes,),
                )

    def _seed(self, channels=None, capability_url="https://api.oms.test/v1/shift-offers/raw-token?existing=1"):
        channels = channels or ["email"]
        with self.storage.connection() as connection:
            seeded = seed_offer_notification(
                connection,
                person_id=self.person_id,
                channels=channels,
            )
            connection.execute(
                "UPDATE offer_notifications SET offer_url_encrypted = %s WHERE id = %s",
                (encrypt_offer_url(capability_url), seeded["notification_id"]),
            )
        self.offer_ids.append(seeded["offer_id"])
        return seeded

    def _unique_ip(self, suffix: int = 0) -> str:
        value = f"10.{self.person_id % 250 + 1}.{suffix + 1}.{int(self.person_id % 200) + 1}"
        self.ips.append(value)
        return value

    def test_redirect_records_first_click_and_does_not_log_tokens(self):
        seeded = self._seed()
        attempt = seeded["attempts"][0]
        now = utcnow()
        with self.assertNoLogs("app.offer_links", level="DEBUG"), self.assertNoLogs(
            "app.offer_delivery", level="DEBUG"
        ):
            location = self.service.resolve_redirect(
                attempt["token"], self._unique_ip(), now=now
            )
        parts = urlsplit(location)
        query = parse_qs(parts.query)
        self.assertEqual(parts.path, "/v1/shift-offers/raw-token")
        self.assertEqual(query["existing"], ["1"])
        self.assertEqual(query["track"], [attempt["token"]])
        with self.storage.connection() as connection:
            first = connection.execute(
                "SELECT first_clicked_at FROM notification_attempts WHERE id = %s",
                (attempt["id"],),
            ).fetchone()["first_clicked_at"]
        self.assertEqual(first, now)
        # Repeated click does not move first_clicked_at.
        self.service.resolve_redirect(attempt["token"], self._unique_ip(1), now=now + timedelta(seconds=5))
        with self.storage.connection() as connection:
            second = connection.execute(
                "SELECT first_clicked_at FROM notification_attempts WHERE id = %s",
                (attempt["id"],),
            ).fetchone()["first_clicked_at"]
        self.assertEqual(second, first)

    def test_unknown_or_inactive_token_returns_not_found(self):
        with self.assertRaises(OfferLinkNotFound):
            self.service.resolve_redirect("unknown-token", "127.0.0.1")
        with self.assertRaises(OfferLinkNotFound):
            self.service.confirm("unknown-token")
        seeded = self._seed()
        with self.storage.connection() as connection:
            connection.execute(
                "UPDATE notification_attempts SET status = 'cancelled' WHERE id = %s",
                (seeded["attempts"][0]["id"],),
            )
        with self.assertRaises(OfferLinkNotFound):
            self.service.resolve_redirect(seeded["attempts"][0]["token"], "127.0.0.1")

    def test_rate_limit_is_independent_for_ip_across_tokens_and_for_token_across_ips(self):
        seeded_a = self._seed()
        seeded_b = self._seed()
        token_a = seeded_a["attempts"][0]["token"]
        token_b = seeded_b["attempts"][0]["token"]
        now = utcnow()
        ip1 = self._unique_ip()
        ip2 = self._unique_ip(1)
        ip3 = self._unique_ip(2)
        with mock.patch.object(settings, "offer_link_rate_limit_per_minute", 2):
            self.service.resolve_redirect(token_a, ip1, now=now)
            self.service.resolve_redirect(token_a, ip1, now=now)
            with self.assertRaises(OfferLinkRateLimited) as limited:
                self.service.resolve_redirect(token_b, ip1, now=now)
            self.assertGreaterEqual(limited.exception.retry_after, 1)
            self.assertLessEqual(limited.exception.retry_after, 60)
            # Another IP is not blocked for token_b.
            self.service.resolve_redirect(token_b, ip2, now=now)
            self.service.resolve_redirect(token_b, ip2, now=now)
            # Token limit triggers across distinct IPs.
            with self.assertRaises(OfferLinkRateLimited):
                self.service.resolve_redirect(token_b, ip3, now=now)

    def test_route_returns_302_and_maps_errors(self):
        seeded = self._seed()
        attempt = seeded["attempts"][0]
        request = types.SimpleNamespace(client=types.SimpleNamespace(host=self._unique_ip()))
        with mock.patch.object(offer_links, "offer_link_service", self.service):
            response = offer_links.follow_offer_link(attempt["token"], request)
        self.assertEqual(response.status_code, 302)
        self.assertIn(f"track={attempt['token']}", response.headers["location"])
        with mock.patch.object(offer_links, "offer_link_service", self.service):
            with self.assertRaises(HTTPException) as missing:
                offer_links.follow_offer_link("missing-token", request)
        self.assertEqual(missing.exception.status_code, 404)
        self.assertEqual(missing.exception.detail["code"], "offer_link_not_found")
        fake = mock.MagicMock()
        fake.resolve_redirect.side_effect = OfferLinkRateLimited(17)
        with mock.patch.object(offer_links, "offer_link_service", fake):
            with self.assertRaises(HTTPException) as limited:
                offer_links.follow_offer_link("tok", request)
        self.assertEqual(limited.exception.status_code, 429)
        self.assertEqual(limited.exception.detail["code"], "offer_link_rate_limited")
        self.assertEqual(limited.exception.headers["Retry-After"], "17")
        fake.confirm.return_value = {"confirmed": True}
        with mock.patch.object(offer_links, "offer_link_service", fake):
            self.assertEqual(offer_links.confirm_offer_link("tok"), {"confirmed": True})
        fake.confirm.side_effect = OfferLinkNotFound()
        with mock.patch.object(offer_links, "offer_link_service", fake):
            with self.assertRaises(HTTPException) as confirm_missing:
                offer_links.confirm_offer_link("tok")
        self.assertEqual(confirm_missing.exception.status_code, 404)

    def test_confirm_is_idempotent_and_recalculates_attribution_within_grace(self):
        sent_at = utcnow() - timedelta(minutes=10)
        with self.storage.connection() as connection:
            seeded = seed_offer_notification(
                connection,
                person_id=self.person_id,
                channels=["email", "telegram"],
            )
            connection.execute(
                "UPDATE notification_attempts SET status = 'sent', send_count = 1, sent_at = %s WHERE notification_id = %s",
                (sent_at, seeded["notification_id"]),
            )
            connection.execute(
                "UPDATE offer_notifications SET status = 'delivered', first_delivered_at = %s, offer_url_encrypted = %s WHERE id = %s",
                (
                    sent_at,
                    encrypt_offer_url("https://api.oms.test/v1/shift-offers/raw"),
                    seeded["notification_id"],
                ),
            )
        self.offer_ids.append(seeded["offer_id"])
        token = next(a for a in seeded["attempts"] if a["channel_code"] == "email")["token"]
        confirmed_time = utcnow()
        response_time = confirmed_time + timedelta(seconds=5)
        event = response_event(
            "operations.offer.won",
            offer_id=seeded["offer_id"],
            person_id=self.person_id,
            responded_at=response_time,
            version=1,
        )
        self.storage.process_event(event, publisher=lambda *_args: None)
        with self.storage.connection() as connection:
            notification = connection.execute(
                "SELECT first_response_source FROM offer_notifications WHERE id = %s",
                (seeded["notification_id"],),
            ).fetchone()
        self.assertEqual(notification["first_response_source"], "in_app_unattributed")

        # Scanner click without confirm does not change attribution.
        self.service.resolve_redirect(token, self._unique_ip(), now=confirmed_time)
        with self.storage.connection() as connection:
            notification = connection.execute(
                "SELECT first_response_source FROM offer_notifications WHERE id = %s",
                (seeded["notification_id"],),
            ).fetchone()
        self.assertEqual(notification["first_response_source"], "in_app_unattributed")

        # Confirm processed after the response event but within grace: confirmed_at <= first_response_at.
        first_confirm = self.service.confirm(token, now=confirmed_time)
        self.assertEqual(first_confirm, {"confirmed": True})
        with self.storage.connection() as connection:
            notification = connection.execute(
                "SELECT first_response_source FROM offer_notifications WHERE id = %s",
                (seeded["notification_id"],),
            ).fetchone()
            attempt = connection.execute(
                "SELECT confirmed_at, response_source, response_type FROM notification_attempts WHERE tracking_token_hash = %s",
                (seeded["attempts"][0]["token_hash"],),
            ).fetchone()
        self.assertEqual(notification["first_response_source"], "tracking_link")
        self.assertEqual(attempt["response_source"], "tracking_link")
        self.assertEqual(attempt["response_type"], "accepted")
        self.assertEqual(attempt["confirmed_at"], confirmed_time)

        # Repeated confirm is idempotent.
        self.service.confirm(token, now=confirmed_time + timedelta(seconds=10))
        with self.storage.connection() as connection:
            attempt2 = connection.execute(
                "SELECT confirmed_at FROM notification_attempts WHERE tracking_token_hash = %s",
                (seeded["attempts"][0]["token_hash"],),
            ).fetchone()
        self.assertEqual(attempt2["confirmed_at"], confirmed_time)

    def test_confirm_after_grace_does_not_change_attribution(self):
        sent_at = utcnow() - timedelta(minutes=10)
        with self.storage.connection() as connection:
            seeded = seed_offer_notification(
                connection,
                person_id=self.person_id,
                channels=["email", "telegram"],
            )
            connection.execute(
                "UPDATE notification_attempts SET status = 'sent', send_count = 1, sent_at = %s WHERE notification_id = %s",
                (sent_at, seeded["notification_id"]),
            )
            connection.execute(
                "UPDATE offer_notifications SET status = 'delivered', first_delivered_at = %s WHERE id = %s",
                (sent_at, seeded["notification_id"]),
            )
        self.offer_ids.append(seeded["offer_id"])
        response_time = utcnow()
        event = response_event(
            "operations.offer.declined",
            offer_id=seeded["offer_id"],
            person_id=self.person_id,
            responded_at=response_time,
            version=1,
        )
        self.storage.process_event(event, publisher=lambda *_args: None)
        token = next(a for a in seeded["attempts"] if a["channel_code"] == "email")["token"]
        self.service.confirm(token, now=response_time + timedelta(seconds=301))
        with self.storage.connection() as connection:
            notification = connection.execute(
                "SELECT first_response_source FROM offer_notifications WHERE id = %s",
                (seeded["notification_id"],),
            ).fetchone()
        self.assertEqual(notification["first_response_source"], "in_app_unattributed")

    def test_reconciler_removes_stale_rate_limit_windows(self):
        now = utcnow()
        key_hash = sha256_hex(f"cleanup-{self.person_id}")
        with self.storage.connection() as connection:
            connection.execute(
                """
                INSERT INTO offer_link_rate_limits (
                    dimension, key_hash, window_started_at, request_count, updated_at
                ) VALUES ('ip', %s, %s, 1, %s)
                ON CONFLICT (dimension, key_hash) DO UPDATE
                SET window_started_at = EXCLUDED.window_started_at,
                    request_count = EXCLUDED.request_count,
                    updated_at = EXCLUDED.updated_at
                """,
                (key_hash, now - timedelta(hours=2), now - timedelta(hours=2)),
            )
        result = OfferDeliveryReconciler(
            storage=self.storage, publisher=lambda *_args, **_kwargs: None
        ).reconcile_once(now=now)
        self.assertGreaterEqual(result["deleted_rate_limits"], 1)
        with self.storage.connection() as connection:
            row = connection.execute(
                "SELECT 1 FROM offer_link_rate_limits WHERE dimension = 'ip' AND key_hash = %s",
                (key_hash,),
            ).fetchone()
        self.assertIsNone(row)


if __name__ == "__main__":
    unittest.main()
