from ingestor.events import parse_event


def test_reads_did_and_seq():
    msg = '{"payload": {"did": "did:plc:abc", "seq": 5}}'
    assert parse_event(msg) == ("did:plc:abc", 5)

def test_event_without_record():
    msg = '{"payload": {"$type": "identity", "did": "did:plc:abc", "seq": 6}}'
    assert parse_event(msg) == ("did:plc:abc", 6)

def test_broken_json():
    assert parse_event("not json") == ("", None)

def test_missing_payload():
    assert parse_event('{"$type": "message"}') == ("", None)