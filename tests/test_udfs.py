"""Unit tests for custom UDFs."""
import pytest
from src.utils.udfs import classify_device, compute_session_score, revenue_bucket, get_time_period, extract_category_levels


@pytest.mark.unit
class TestClassifyDevice:
    def test_iphone(self):
        assert classify_device("Mozilla/5.0 (iPhone; CPU iPhone OS 17_0)") == "mobile"

    def test_android(self):
        assert classify_device("Mozilla/5.0 (Linux; Android 14; Pixel 8)") == "mobile"

    def test_windows(self):
        assert classify_device("Mozilla/5.0 (Windows NT 10.0; Win64; x64)") == "desktop"

    def test_ipad(self):
        assert classify_device("Mozilla/5.0 (iPad; CPU OS 17_0)") == "tablet"

    def test_bot(self):
        assert classify_device("Mozilla/5.0 (compatible; Googlebot/2.1)") == "bot"

    def test_none(self):
        assert classify_device(None) == "unknown"


@pytest.mark.unit
class TestSessionScore:
    def test_zero(self):
        assert compute_session_score(0, 0, 0, False) == 0.0

    def test_page_views(self):
        assert compute_session_score(5, 0, 0, False) == 5.0

    def test_time_capped(self):
        assert compute_session_score(0, 9999, 0, False) == 10.0

    def test_purchase_bonus(self):
        assert compute_session_score(1, 0, 0, True) == 11.0


@pytest.mark.unit
class TestRevenueBucket:
    def test_micro(self):
        assert revenue_bucket(5.0) == "micro"

    def test_small(self):
        assert revenue_bucket(25.0) == "small"

    def test_medium(self):
        assert revenue_bucket(100.0) == "medium"

    def test_large(self):
        assert revenue_bucket(500.0) == "large"

    def test_whale(self):
        assert revenue_bucket(5000.0) == "whale"

    def test_none(self):
        assert revenue_bucket(None) == "unknown"


@pytest.mark.unit
class TestTimePeriod:
    def test_morning(self):
        assert get_time_period(8) == "morning"

    def test_afternoon(self):
        assert get_time_period(14) == "afternoon"

    def test_evening(self):
        assert get_time_period(19) == "evening"

    def test_night(self):
        assert get_time_period(2) == "night"


@pytest.mark.unit
class TestCategoryLevels:
    def test_three_levels(self):
        assert extract_category_levels("Electronics > Phones > Smartphones") == ["Electronics", "Phones", "Smartphones"]

    def test_none(self):
        assert extract_category_levels(None) is None
