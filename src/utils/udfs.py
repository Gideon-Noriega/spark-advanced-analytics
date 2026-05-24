"""Custom User Defined Functions for clickstream analytics."""
from urllib.parse import urlparse, parse_qs
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StringType, StructType, StructField, FloatType, ArrayType,
)


def parse_url_components(url):
    """Extract domain, path, and query parameters from a URL."""
    if url is None:
        return None
    try:
        parsed = urlparse(url)
        return (parsed.netloc, parsed.path, str(parse_qs(parsed.query)), parsed.scheme)
    except Exception:
        return ("", "", "{}", "")


url_schema = StructType([
    StructField("domain", StringType(), True),
    StructField("path", StringType(), True),
    StructField("query_params", StringType(), True),
    StructField("scheme", StringType(), True),
])
parse_url_udf = F.udf(parse_url_components, url_schema)


DEVICE_PATTERNS = {
    "mobile": ["iphone", "android", "mobile", "samsung", "pixel"],
    "tablet": ["ipad", "tablet", "kindle"],
    "desktop": ["windows", "macintosh", "linux", "chrome os"],
    "bot": ["bot", "crawler", "spider", "scraper"],
}


def classify_device(user_agent):
    """Classify device type from user agent string."""
    if user_agent is None:
        return "unknown"
    ua_lower = user_agent.lower()
    for device_type, patterns in DEVICE_PATTERNS.items():
        if any(p in ua_lower for p in patterns):
            return device_type
    return "other"


classify_device_udf = F.udf(classify_device, StringType())


def compute_session_score(page_views, time_on_site_seconds, items_added, purchased):
    """Compute engagement score for a user session."""
    score = 0.0
    if page_views:
        score += page_views * 1.0
    if time_on_site_seconds:
        score += min(time_on_site_seconds / 300.0, 5.0) * 2.0
    if items_added:
        score += items_added * 3.0
    if purchased:
        score += 10.0
    return round(score, 2)


session_score_udf = F.udf(compute_session_score, FloatType())


def extract_category_levels(category_path):
    """Split hierarchical category path into levels."""
    if category_path is None:
        return None
    return [c.strip() for c in category_path.split(">")]


category_levels_udf = F.udf(extract_category_levels, ArrayType(StringType()))


def revenue_bucket(amount):
    """Categorize order amount into revenue buckets."""
    if amount is None:
        return "unknown"
    if amount < 10:
        return "micro"
    elif amount < 50:
        return "small"
    elif amount < 200:
        return "medium"
    elif amount < 1000:
        return "large"
    else:
        return "whale"


revenue_bucket_udf = F.udf(revenue_bucket, StringType())


def get_time_period(hour):
    """Map hour of day to named time period."""
    if hour is None:
        return "unknown"
    if 6 <= hour < 12:
        return "morning"
    elif 12 <= hour < 17:
        return "afternoon"
    elif 17 <= hour < 21:
        return "evening"
    else:
        return "night"


time_period_udf = F.udf(get_time_period, StringType())
