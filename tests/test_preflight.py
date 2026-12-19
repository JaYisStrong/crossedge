from recorder.preflight import interpret_geoblock
from recorder.ws import source_ts_from_ms


def test_geoblock_interpretation_does_not_keep_ip():
    result = interpret_geoblock({"blocked": False, "country": "PH",
                                 "ip": "2001:db8::1"})
    assert result == {"blocked": False, "country": "PH", "ip_recorded": True}
    assert "2001:db8::1" not in result


def test_source_ts_conversion():
    assert source_ts_from_ms(1795882500000) == "2026-11-28T16:15:00.000+00:00"
    assert source_ts_from_ms(None) is None
