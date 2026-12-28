"""Ghép các bước EPP v4 thành một luồng DataFrame PySpark."""

from typing import NamedTuple

from pyspark.sql import DataFrame

from machine_learning.config import OBSERVATION_WINDOWS
from machine_learning.features import build_features
from machine_learning.labels import attach_purchase_labels
from machine_learning.popularity import build_daily_popularity
from machine_learning.prefix import build_prefixes
from machine_learning.session_split import assign_session_split


class EPPResult(NamedTuple):
    """Các bảng kết quả lazy của pipeline, chưa ghi vào Lakehouse."""

    features: DataFrame
    audit: DataFrame
    popularity: DataFrame


def build_epp_dataset(
    events: DataFrame,
    sessions: DataFrame,
    progress: DataFrame,
    event_sessions: DataFrame,
    observation_windows: tuple[int, ...] = OBSERVATION_WINDOWS,
) -> EPPResult:
    """Tạo split, popularity, prefix, f14 và label theo EPP notebook v4.

    `sessions` là session đã được phân hệ sở hữu cung cấp; hàm không tạo hay
    sửa session. DataFrame đầu vào phải cùng snapshot. Kết quả còn lazy và
    chưa ghi Delta. `audit` có một hàng cho mỗi session × T.
    """
    split_sessions = assign_session_split(sessions, progress)
    popularity = build_daily_popularity(events, sessions, event_sessions)
    prefix, observations, audit = build_prefixes(
        events, split_sessions, event_sessions, observation_windows=observation_windows,
    )
    features = build_features(prefix, observations, popularity)
    labeled = attach_purchase_labels(features, events, sessions, progress, event_sessions)
    return EPPResult(features=labeled, audit=audit, popularity=popularity)
