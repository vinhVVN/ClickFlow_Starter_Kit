"""Stable identity. Never derive event_id from Spark partition IDs or Kafka offsets."""
import hashlib
import json
from datetime import datetime, timezone
SOURCES = frozenset(('multi_category', 'cosmetics'))

def stable_hash(*parts):
    raw = json.dumps(list(parts), ensure_ascii=False, separators=(',', ':')).encode('utf-8')
    return hashlib.sha256(raw).hexdigest()

def event_id(source_id, source_file_id, logical_row_number):
    if source_id not in SOURCES or not isinstance(logical_row_number, int) or logical_row_number < 1:
        raise ValueError('Invalid source or row number')
    if len(source_file_id) != 64 or any(c not in '0123456789abcdef' for c in source_file_id):
        raise ValueError('Expected lowercase SHA256 source_file_id')
    return stable_hash(source_id, source_file_id, logical_row_number)

def batch_id(source_id, source_file_id, date, chunk_index):
    return 'b_' + stable_hash(source_id, source_file_id, date, chunk_index)

def entity_key(source_id, value):
    if source_id not in SOURCES: raise ValueError('Unknown source')
    return source_id + ':' + str(int(value))

def session_key(source_id, user_id, user_session):
    if source_id not in SOURCES or user_session is None or not str(user_session).strip():
        raise ValueError('Missing session or source')
    return stable_hash(source_id, str(int(user_id)), str(user_session).strip())

def feature_id(session, observation_time, policy_version='v1'):
    if isinstance(observation_time, str):
        observation_time = datetime.fromisoformat(observation_time.replace('Z', '+00:00'))
    if observation_time.tzinfo is None: raise ValueError('Timestamp must be timezone-aware')
    stamp = observation_time.astimezone(timezone.utc).strftime('%Y-%m-%dT%H:%M:%S.%fZ')
    return stable_hash(session, stamp, policy_version)
