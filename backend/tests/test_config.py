import pytest

from config import BrokerInfo, Settings, load_settings, parse_brokers


def test_defaults_describe_the_three_broker_cluster():
    settings = Settings()
    assert settings.bootstrap_servers == ("localhost:9092", "localhost:9093", "localhost:9094")
    assert settings.partitions == 9
    assert settings.replication_factor == 3
    assert settings.min_insync_replicas == 2
    assert [b.container for b in settings.brokers] == ["kafka-broker-1", "kafka-broker-2", "kafka-broker-3"]


def test_fault_injection_is_off_by_default():
    assert Settings().enable_fault_injection is False
    assert load_settings({}).enable_fault_injection is False


def test_load_settings_with_empty_environment_matches_defaults():
    assert load_settings({}) == Settings()


def test_load_settings_reads_overrides():
    env = {
        "KAFKA_BOOTSTRAP_SERVERS": "a:1, b:2 ,",
        "KAFKA_TOPIC": "custom",
        "KAFKA_PARTITIONS": "15",
        "KAFKA_REPLICATION_FACTOR": "5",
        "KAFKA_MIN_ISR": "3",
        "CONSUMER_COUNT": "4",
        "MAX_RETAINED_EVENTS": "50",
        "ACK_TIMEOUT_SECONDS": "2.5",
        "CORS_ORIGINS": "http://a.test,http://b.test",
        "ENABLE_FAULT_INJECTION": "true",
    }
    settings = load_settings(env)
    assert settings.bootstrap_servers == ("a:1", "b:2")
    assert settings.topic == "custom"
    assert settings.partitions == 15
    assert settings.replication_factor == 5
    assert settings.min_insync_replicas == 3
    assert settings.consumer_count == 4
    assert settings.max_retained_events == 50
    assert settings.ack_timeout_seconds == 2.5
    assert settings.cors_origins == ("http://a.test", "http://b.test")
    assert settings.enable_fault_injection is True


@pytest.mark.parametrize("value,expected", [("1", True), ("true", True), ("YES", True), ("on", True),
                                            ("0", False), ("false", False), ("no", False), ("", False)])
def test_fault_injection_flag_parsing(value, expected):
    assert load_settings({"ENABLE_FAULT_INJECTION": value}).enable_fault_injection is expected


def test_invalid_integer_names_the_variable():
    with pytest.raises(ValueError, match="KAFKA_PARTITIONS"):
        load_settings({"KAFKA_PARTITIONS": "many"})


def test_invalid_float_names_the_variable():
    with pytest.raises(ValueError, match="ACK_TIMEOUT_SECONDS"):
        load_settings({"ACK_TIMEOUT_SECONDS": "soon"})


def test_parse_brokers_supports_any_number_of_brokers():
    raw = ",".join(f"{i}=localhost:{9091 + i}=kafka-{i}" for i in range(1, 6))
    brokers = parse_brokers(raw)
    assert len(brokers) == 5
    assert brokers[4] == BrokerInfo(5, "localhost", 9096, "kafka-5")


def test_brokers_drive_the_default_bootstrap_list():
    settings = load_settings({"KAFKA_BROKERS": "1=h1:1001=c1,2=h2:1002=c2"})
    assert settings.bootstrap_servers == ("h1:1001", "h2:1002")
    assert [b.container for b in settings.brokers] == ["c1", "c2"]


def test_explicit_bootstrap_wins_over_brokers():
    settings = load_settings({"KAFKA_BROKERS": "1=h1:1001=c1", "KAFKA_BOOTSTRAP_SERVERS": "x:9"})
    assert settings.bootstrap_servers == ("x:9",)


@pytest.mark.parametrize("bad", ["1=localhost=c1", "x=localhost:9092=c1", "1=localhost:9092", "garbage"])
def test_parse_brokers_rejects_malformed_entries(bad):
    with pytest.raises(ValueError, match="KAFKA_BROKERS"):
        parse_brokers(bad)
