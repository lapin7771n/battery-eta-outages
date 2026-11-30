from datetime import datetime, timedelta

from ua_outages.models import KYIV

from outage_feed.stale import main, stale

NOW = datetime(2026, 11, 30, 11, 10, tzinfo=KYIV)


def entry(ok, age=None, source="alerts.energy"):
    stamp = None if age is None else (NOW - age).isoformat()
    return {"updatedAt": stamp, "source": source, "ok": ok}


def test_stale_lists_failing_operators_after_an_hour_and_any_operator_after_two(tmp_path, capsys):
    index = {
        "zaporizhzhia-oe": entry(True, timedelta(hours=3)),
        "dtek-kem": {"updatedAt": None, "source": None, "ok": False},
        "chernivtsi-oe": entry(False, timedelta(hours=2)),
        "kharkiv-oe": entry(True, timedelta(hours=2)),
        "poltava-oe": entry(False, timedelta(minutes=30)),
        "vinnytsia-oe": entry(False, timedelta(hours=1)),
        "dtek-oem": {"updatedAt": "2026-11-30T11:00:00", "source": "alerts.energy", "ok": False},
        "alertsCheckedAt": NOW.isoformat(),
        "alertsAreas": {"poltava-oe": {"change": [], "fetchedAt": NOW.isoformat()}},
    }

    assert stale(index, NOW) == (
        "- `chernivtsi-oe`: last good schedule 2026-11-30 09:10 Kyiv time (alerts.energy)\n"
        "- `dtek-kem`: last good schedule never\n"
        "- `dtek-oem`: last good schedule never (alerts.energy)\n"
        "- `zaporizhzhia-oe`: last good schedule 2026-11-30 08:10 Kyiv time (alerts.energy)"
    )

    fresh = tmp_path / "fresh.json"
    fresh.write_text('{"poltava-oe": {"ok": true, "updatedAt": null}}')
    main([str(fresh)])
    assert capsys.readouterr().out == ""
