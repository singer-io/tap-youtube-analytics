import unittest
from datetime import datetime, timezone

from base import YoutubeAnalyticsBaseTest


class TestDateParsing(unittest.TestCase):
    def test_fractional_record_timestamp_matches_bookmark(self):
        record_time = YoutubeAnalyticsBaseTest.parse_date(
            "2026-07-27T18:31:31.123456Z"
        )
        self.assertEqual(
            record_time,
            datetime(2026, 7, 27, 18, 31, 31, 123456, tzinfo=timezone.utc),
        )
        self.assertEqual(
            YoutubeAnalyticsBaseTest.parse_date("2026-07-27T18:31:31.000000Z"),
            YoutubeAnalyticsBaseTest.parse_date("2026-07-27T18:31:31Z"),
        )

    def test_offset_timestamp_is_normalized_to_utc(self):
        parsed = YoutubeAnalyticsBaseTest.parse_date(
            "2026-07-27T18:31:31.123456+05:30"
        )
        self.assertEqual(
            parsed,
            datetime(2026, 7, 27, 13, 1, 31, 123456, tzinfo=timezone.utc),
        )
        self.assertEqual(parsed.utcoffset().total_seconds(), 0)

    def test_date_only_is_midnight_utc(self):
        self.assertEqual(
            YoutubeAnalyticsBaseTest.parse_date("2026-07-27"),
            datetime(2026, 7, 27, tzinfo=timezone.utc),
        )
