"""Tests for importing missing Plugwise consumption hours into Recorder."""

from datetime import UTC, datetime, timedelta
import logging
from unittest.mock import AsyncMock, Mock

from plugwise_usb.api import (
    EnergyHistoryCursor,
    EnergyHistoryPage,
    HistoricalEnergyReading,
    NodeFeature,
)
import pytest

from homeassistant.components.plugwise_usb.const import DOMAIN, NODES
from homeassistant.components.plugwise_usb.energy_history import (
    EnergyHistorySync,
    async_import_hours,
)
from homeassistant.components.plugwise_usb.sensor import PlugwiseEnergyTotalSensor
from homeassistant.components.recorder import get_instance
from homeassistant.components.recorder.statistics import statistics_during_period
from homeassistant.core import HomeAssistant
from homeassistant.helpers import device_registry as dr
from homeassistant.helpers.entity_component import EntityComponent

HOUR = timedelta(hours=1)
START = datetime(2026, 8, 1, 10, tzinfo=UTC)
STATISTIC = f"{DOMAIN}:1111111111111111_consumption"


@pytest.fixture(autouse=True)
def auto_enable_custom_integrations(recorder_mock, enable_custom_integrations) -> None:
    """Start Recorder before the integration fixture requests Home Assistant."""


async def _read_stats(hass: HomeAssistant, end: datetime) -> list:
    recorder = get_instance(hass)
    stats = await recorder.async_add_executor_job(
        statistics_during_period,
        hass,
        START,
        end,
        {STATISTIC},
        "hour",
        None,
        {"state", "sum"},
    )
    return stats[STATISTIC]


async def test_backfill_repairs_cumulative_totals(
    recorder_mock, hass: HomeAssistant
) -> None:
    """Insert a missing hour in real Recorder and rebase later sums once."""
    end = START + 4 * HOUR
    await async_import_hours(
        hass,
        STATISTIC,
        "Test Circle",
        {START: 0.1, START + 2 * HOUR: 0.2, START + 3 * HOUR: 0.0},
        end,
    )
    missing = {START + HOUR: 0.3}
    await async_import_hours(hass, STATISTIC, "Test Circle", missing, end)
    rows = await _read_stats(hass, end)
    assert [row["start"] for row in rows] == [
        (START + i * HOUR).timestamp() for i in range(4)
    ]
    assert [row["state"] for row in rows] == pytest.approx([0.1, 0.3, 0.2, 0.0])
    assert [row["sum"] for row in rows] == pytest.approx([0.1, 0.4, 0.6, 0.6])
    await async_import_hours(hass, STATISTIC, "Test Circle", missing, end)
    assert await _read_stats(hass, end) == rows
    await async_import_hours(hass, STATISTIC, "Test Circle", {end: 0.4}, end + HOUR)
    assert (await _read_stats(hass, end + HOUR))[-1]["sum"] == pytest.approx(1.0)


async def test_energy_total_sensor_restores_and_tracks_recorder(
    recorder_mock, hass: HomeAssistant
) -> None:
    """Restore the existing total and publish new hours and backfill corrections."""
    end = START + 3 * HOUR
    await async_import_hours(
        hass, STATISTIC, "Test Circle", {START: 0.1, START + 2 * HOUR: 0.2}, end
    )

    component = EntityComponent(logging.getLogger(__name__), "sensor", hass)
    sensor = PlugwiseEnergyTotalSensor("1111111111111111", "Test Circle")
    sensor.entity_id = "sensor.test_circle_energy_total"
    await component.async_add_entities([sensor])
    assert float(hass.states.get(sensor.entity_id).state) == pytest.approx(0.3)

    missing = {START + HOUR: 0.3}
    await async_import_hours(hass, STATISTIC, "Test Circle", missing, end)
    assert float(hass.states.get(sensor.entity_id).state) == pytest.approx(0.6)
    await async_import_hours(hass, STATISTIC, "Test Circle", missing, end)
    assert float(hass.states.get(sensor.entity_id).state) == pytest.approx(0.6)
    await async_import_hours(hass, STATISTIC, "Test Circle", {end: 0.4}, end + HOUR)
    assert float(hass.states.get(sensor.entity_id).state) == pytest.approx(1.0)


async def test_weekly_audit_backfills_old_gap_after_registration(
    recorder_mock,
    hass: HomeAssistant,
    mock_config_entry,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Plan a scan including old gaps, preserve its cursor, and exclude pre-registration hours."""
    mock_config_entry.add_to_hass(hass)
    mac = "1111111111111111"
    end = START + timedelta(days=20)
    registry = dr.async_get(hass)
    registered = Mock(
        created_at=START - timedelta(minutes=5),
        config_entries={mock_config_entry.entry_id},
    )
    monkeypatch.setattr(registry, "async_get_device", Mock(return_value=registered))
    node = Mock(mac=mac, is_loaded=True, available=True, features=(NodeFeature.ENERGY,))
    cursor = EnergyHistoryCursor(90, 100)
    node.read_energy_history = AsyncMock(
        side_effect=[
            EnergyHistoryPage((HistoricalEnergyReading(end, 0.1),), None),
            EnergyHistoryPage((), cursor),
            EnergyHistoryPage((HistoricalEnergyReading(START + HOUR, 0),), None),
        ]
    )
    mock_config_entry.runtime_data = {NODES: {mac: Mock(node=node)}}

    sync = EnergyHistorySync(hass, mock_config_entry)
    await sync._async_pass(end)
    assert sync.audits[mac].cursor == cursor
    assert min(sync.audits[mac].missing) == START
    await sync._async_pass(end + timedelta(seconds=2))
    node.read_energy_history.assert_awaited()
    assert node.read_energy_history.await_args.kwargs["cursor"] == cursor
    assert node.read_energy_history.await_args.args[0] == START
    assert not sync.audits
    rows = await _read_stats(hass, end)
    assert rows[0]["start"] == START.timestamp()
    assert rows[0]["state"] == 0
    assert rows[-1]["sum"] == pytest.approx(0.1)
