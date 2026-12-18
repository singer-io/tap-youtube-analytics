from base import YoutubeAnalyticsBaseTest
from tap_tester.base_suite_tests.all_fields_test import AllFieldsTest


class YoutubeAnalyticsAllFields(AllFieldsTest, YoutubeAnalyticsBaseTest):
    """Ensure running the tap with all streams and fields selected results in
    the replication of all fields."""

    NEWLY_DISCOVERED_STREAMS = {
        "playlist_basic",
        "channel_demographics",
        "channel_province",
        "channel_device_os",
        "playlist_device_os",
        "channel_playback_location",
        "playlist_playback_location",
        "playlist_province",
        "playlist_combined",
        "channel_traffic_source",
        "channel_subtitles",
        "playlist_traffic_source",
        "channel_combined"
    }

    # We don't get these fields in API response
    MISSING_FIELDS = {
        "playlists": [
            'snippet',
            'status',
            'content_details',
            'player'
        ],
        "videos": [
            'status',
            'content_details',
            'statistics',
            'player'
        ]
    }

    # NOTE: channel_basic is excluded from streams_to_test() below (no viewer
    # activity on the test account), so no KEYS_WITH_NO_DATA entry is needed
    # for it here.
    KEYS_WITH_NO_DATA = {}

    @staticmethod
    def name():
        return "tap_tester_youtube_analytics_all_fields_test"

    @classmethod
    def expected_stream_names(cls):
        return super().expected_stream_names().union(cls.NEWLY_DISCOVERED_STREAMS)

    def streams_to_test(self):
        streams_to_exclude = self.get_streams_to_exclude().union({
            # channel_basic has an accessible, existing reporting job, but the
            # test channel has no recorded viewer activity, so every report
            # for this type is empty. Covered at the discovery level only.
            "channel_basic",
        })
        return self.expected_stream_names().difference(streams_to_exclude)
