import json

import pytest
from pydantic import ValidationError

from models.events import INTERACTION_EVENT_TYPES, EventType, StreamEvent
from tests.conftest import make_stream_event


def test_event_round_trips_through_json():
    event = make_stream_event(EventType.CONTENT_LIKE, {"post_id": "p1"})
    payload = json.loads(json.dumps(event.model_dump(mode="json")))
    assert StreamEvent(**payload) == event


def test_event_type_serializes_to_its_value():
    payload = make_stream_event(EventType.USER_REGISTRATION).model_dump(mode="json")
    assert payload["event_type"] == "user_registration"


def test_unknown_event_type_is_rejected():
    payload = make_stream_event().model_dump(mode="json")
    payload["event_type"] = "not_a_real_type"
    with pytest.raises(ValidationError):
        StreamEvent(**payload)


@pytest.mark.parametrize("missing", ["event_id", "user_id", "session_id", "data", "event_type"])
def test_required_fields(missing):
    payload = make_stream_event().model_dump(mode="json")
    del payload[missing]
    with pytest.raises(ValidationError):
        StreamEvent(**payload)


def test_timestamp_defaults_to_now_when_omitted():
    payload = make_stream_event().model_dump(mode="json")
    del payload["timestamp"]
    assert StreamEvent(**payload).timestamp is not None


def test_interaction_types_are_the_dashboard_definition():
    assert set(INTERACTION_EVENT_TYPES) == {
        EventType.CONTENT_LIKE, EventType.CONTENT_COMMENT, EventType.CONTENT_SHARE,
    }
