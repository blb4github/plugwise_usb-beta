"""Import completed Circle consumption hours into Recorder."""

from asyncio import sleep, timeout
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from itertools import accumulate
import logging

from plugwise_usb.api import (
    EnergyHistoryCursor,
    EnergyHistoryPage,
    NodeFeature,
    PlugwiseNode,
)
from plugwise_usb.exceptions import PlugwiseException

from homeassistant.components.recorder import get_instance
from homeassistant.components.recorder.models import (
    StatisticData,
    StatisticMeanType,
    StatisticMetaData,
)
from homeassistant.components.recorder.statistics import (
    StatisticsRow,
    async_add_external_statistics,
    get_last_statistics,
    statistics_during_period,
)
from homeassistant.const import UnitOfEnergy
from homeassistant.core import HomeAssistant
from homeassistant.exceptions import HomeAssistantError
from homeassistant.helpers import device_registry as dr
from homeassistant.helpers.dispatcher import async_dispatcher_send
from homeassistant.helpers.storage import Store
from homeassistant.util import dt as dt_util

from .const import DOMAIN, NODES
from .coordinator import PlugwiseUSBConfigEntry

_LOGGER = logging.getLogger(__name__)
HOUR = timedelta(hours=1)
AUDIT_INTERVAL = timedelta(weeks=1)
RECENT_HOURS = timedelta(hours=2)
PAGE_PAUSE = 2
PAGE_ADDRESSES = 8
ENERGY_TOTAL_SIGNAL = f"{DOMAIN}_energy_total"


@dataclass
class HistoryAudit:
    """A bounded, resumable scan for the missing hours of one device."""

    start: datetime
    end: datetime
    missing: set[datetime]
    cursor: EnergyHistoryCursor | None = None


def _hour_start(timestamp: datetime) -> datetime:
    return timestamp.astimezone(UTC).replace(minute=0, second=0, microsecond=0)


def _first_full_hour(timestamp: datetime) -> datetime:
    start = _hour_start(timestamp)
    return start if start == timestamp else start + HOUR


def consumption_statistic_id(mac: str) -> str:
    """Return the Recorder statistic ID for the node's consumption."""
    return f"{DOMAIN}:{mac.lower()}_consumption"


async def async_get_energy_total(hass: HomeAssistant, statistic_id: str) -> float | None:
    """Restore the most recent cumulative value from Recorder."""
    recorder = get_instance(hass)
    if not await recorder.async_db_ready:
        return None
    rows = await recorder.async_add_executor_job(
        get_last_statistics, hass, 1, statistic_id, False, {"sum"}
    )
    if latest := rows.get(statistic_id):
        return latest[0].get("sum")
    return None


def _hourly_rows(
    hass: HomeAssistant, statistic_id: str, start: datetime, end: datetime
) -> list[StatisticsRow]:
    """Read our statistic rather than relying on a parallel import ledger."""
    return statistics_during_period(
        hass, start, end, {statistic_id}, "hour", None, {"state", "sum"}
    ).get(statistic_id, [])


def _missing_hours(
    start: datetime, end: datetime, rows: list[StatisticsRow]
) -> set[datetime]:
    """Find all missing hours, including holes before the latest statistic."""
    existing = {row["start"] for row in rows if row.get("state") is not None}
    return {
        hour
        for offset in range((end - start) // HOUR)
        if (hour := start + offset * HOUR).timestamp() not in existing
    }


def _rows_to_import(
    readings: dict[datetime, float],
    following: list[StatisticsRow],
    latest: list[StatisticsRow],
) -> list[StatisticData]:
    """Insert new readings and recompute the affected suffix of the running sum."""
    existing = {
        dt_util.utc_from_timestamp(row["start"]): row["state"]
        for row in following
        if row.get("state") is not None
    }
    new = readings.keys() - existing.keys()
    if not new:
        return []
    earliest = min(new)
    all_values = readings | existing
    if following:
        first = following[0]
        baseline = (first.get("sum") or 0.0) - (first.get("state") or 0.0)
    else:
        baseline = (latest[0].get("sum") or 0.0) if latest else 0.0

    baseline += sum(value for start, value in existing.items() if start < earliest)
    hours = sorted(start for start in all_values if start >= earliest)
    sums = accumulate((all_values[start] for start in hours), initial=baseline)
    next(sums)
    return [
        StatisticData(start=start, state=all_values[start], sum=total)
        for start, total in zip(hours, sums, strict=True)
    ]


async def async_import_hours(
    hass: HomeAssistant,
    statistic_id: str,
    name: str,
    readings: dict[datetime, float],
    end: datetime,
) -> None:
    """Import missing hours by timestamp, preserving previously confirmed hours."""
    if not readings:
        return
    recorder = get_instance(hass)
    following = await recorder.async_add_executor_job(
        _hourly_rows, hass, statistic_id, min(readings), end
    )
    latest = []
    if not following:
        latest = (
            await recorder.async_add_executor_job(
                get_last_statistics, hass, 1, statistic_id, False, {"sum"}
            )
        ).get(statistic_id, [])
    rows = _rows_to_import(readings, following, latest)
    if rows:
        metadata = StatisticMetaData(
            statistic_id=statistic_id,
            source=DOMAIN,
            name=name,
            unit_of_measurement=UnitOfEnergy.KILO_WATT_HOUR,
            unit_class="energy",
            has_sum=True,
            mean_type=StatisticMeanType.NONE,
        )
        async_add_external_statistics(hass, metadata, rows)
        # The import is queued. A reader can see the previous state until its
        # transaction commits, even when the recorder queue is already empty.
        first, last = rows[0], rows[-1]
        async with timeout(10):
            while True:
                persisted = await recorder.async_add_executor_job(
                    _hourly_rows,
                    hass,
                    statistic_id,
                    first["start"],
                    last["start"] + HOUR,
                )
                if (
                    len(persisted) == len(rows)
                    and persisted[0]["start"] == first["start"].timestamp()
                    and persisted[0]["state"] == first["state"]
                    and persisted[-1]["sum"] == last["sum"]
                ):
                    break
                await sleep(0.1)
        async_dispatcher_send(
            hass, f"{ENERGY_TOTAL_SIGNAL}_{statistic_id}", last["sum"]
        )


class EnergyHistorySync:
    """Read recent hours and repair older gaps with one page per device per pass."""

    def __init__(self, hass: HomeAssistant, entry: PlugwiseUSBConfigEntry) -> None:
        """Set up tracking for one USB network."""
        self.hass = hass
        self.entry = entry
        self.store = Store[dict[str, str]](
            hass, 1, f"{DOMAIN}.energy_history.{entry.entry_id}"
        )
        self.fallback_starts: dict[str, str] = {}
        self.audits: dict[str, HistoryAudit] = {}
        self.last_recent: dict[str, datetime] = {}
        self.next_audit: dict[str, datetime] = {}

    async def async_run(self) -> None:
        """Run normal imports and weekly audits until the config entry unloads."""
        self.fallback_starts = await self.store.async_load() or {}
        if not await get_instance(self.hass).async_db_ready:
            return

        while True:
            await self._async_pass(dt_util.utcnow())
            await sleep(PAGE_PAUSE if self.audits else 60)

    async def _async_pass(self, now: datetime) -> None:
        end = _hour_start(now)
        coordinators = self.entry.runtime_data[NODES].copy()
        for mac in self.audits.keys() - coordinators.keys():
            self.audits.pop(mac)
        for coordinator in coordinators.values():
            node = coordinator.node
            if not node.is_loaded or NodeFeature.ENERGY not in node.features:
                continue
            if not node.available:
                self.audits.pop(node.mac, None)
                continue
            try:
                await self._async_sync_device(node, now, end)
            except (PlugwiseException, HomeAssistantError, TimeoutError) as exc:
                self.audits.pop(node.mac, None)
                _LOGGER.debug(
                    "Could not read historical energy for %s: %s", node.name, exc
                )

    async def _async_sync_device(
        self, node: PlugwiseNode, now: datetime, end: datetime
    ) -> None:
        recent = self.last_recent.get(node.mac) != end
        plan_audit = node.mac not in self.audits and (
            node.mac not in self.next_audit or now >= self.next_audit[node.mac]
        )
        if not (recent or plan_audit or node.mac in self.audits):
            return
        start = await self._async_start(node)
        if start is None or start >= end:
            return

        statistic_id = consumption_statistic_id(node.mac)
        name = f"{node.name} consumption"
        if plan_audit:
            self.next_audit[node.mac] = now + AUDIT_INTERVAL
            rows = await get_instance(self.hass).async_add_executor_job(
                _hourly_rows, self.hass, statistic_id, start, end
            )
            if missing := _missing_hours(start, end, rows):
                self.audits[node.mac] = HistoryAudit(
                    min(missing), max(missing) + HOUR, missing
                )

        if recent:
            self.last_recent[node.mac] = end
            page = await node.read_energy_history(
                max(start, end - RECENT_HOURS), end, max_addresses=PAGE_ADDRESSES
            )
            imported = await self._async_import_page(statistic_id, name, page, end)
            if audit := self.audits.get(node.mac):
                audit.missing.difference_update(imported)

        if audit := self.audits.get(node.mac):
            if audit.missing:
                page = await node.read_energy_history(
                    audit.start,
                    audit.end,
                    cursor=audit.cursor,
                    max_addresses=PAGE_ADDRESSES,
                )
                imported = await self._async_import_page(
                    statistic_id, name, page, end, audit.missing
                )
                audit.missing.difference_update(imported)
                audit.cursor = page.next_cursor
            if not audit.missing or audit.cursor is None:
                self.audits.pop(node.mac)

    async def _async_start(self, node: PlugwiseNode) -> datetime | None:
        device = dr.async_get(self.hass).async_get_device(
            identifiers={(DOMAIN, node.mac)}
        )
        if device is None or self.entry.entry_id not in device.config_entries:
            return None
        if device.created_at.year >= 2000 and len(device.config_entries) == 1:
            return _first_full_hour(device.created_at)
        if stored := self.fallback_starts.get(node.mac):
            return datetime.fromisoformat(stored)
        start = _first_full_hour(dt_util.utcnow())
        self.fallback_starts[node.mac] = start.isoformat()
        await self.store.async_save(self.fallback_starts)
        return start

    async def _async_import_page(
        self,
        statistic_id: str,
        name: str,
        page: EnergyHistoryPage,
        end: datetime,
        missing: set[datetime] | None = None,
    ) -> dict[datetime, float]:
        readings = {
            start: reading.kwh
            for reading in page.readings
            if (start := reading.interval_end - HOUR) < end
            and (missing is None or start in missing)
        }
        await async_import_hours(self.hass, statistic_id, name, readings, end)
        return readings
