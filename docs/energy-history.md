# Historical Plugwise energy statistics

This test branch imports completed hourly consumption readings from compatible
Circles into Home Assistant Recorder. It adds one external kWh statistic per
device. The existing power, hourly and daily sensor entities remain available.

The first import starts at the first full hour after the device's registration
in Home Assistant. If its Plugwise registration date cannot be established
from the device registry, the integration stores the first full hour after it
begins tracking that device. A weekly audit examines all registered hours,
including gaps older than a week. It reads pages sequentially, with a pause
between passes. Missing hours remain gaps until a record is recovered. A
measured zero is stored as a valid reading.

## Try it on a test Home Assistant instance

1. Install the `feature/energy-history` revision of this integration. Its
   manifest pins the matching Python library commit. Use Recorder and a USB
   network with a single non-critical Circle for the first test.
2. Follow the [library's physical validation procedure](https://github.com/blb4github/python-plugwise-usb/blob/feature/energy-history/docs/energy-history.md)
   before deploying the integration branch if timestamp alignment has not been
   confirmed for that Circle. Give only one application access to the stick.
3. Restart Home Assistant with the branch installed. Once a completed hour
   is imported, find the device's consumption statistic in the statistics
   tools. Its ID is `plugwise_usb:<mac>_consumption`. In the Energy dashboard,
   select the new statistic for that device and replace any existing energy
   source tracking the same consumption.
4. To test repair, leave the Circle powered and pause the HA integration for
   one full hour with a known load. Restart or reload the integration to
   trigger its startup audit. Verify that energy appears at the original hour
   and that a second restart does not increase the same hourly value.

This first version is for hourly consumption logging. Mixed
consumption/production logs, clock corrections, and wraparound on physical
devices still need verification. The scan starts fresh after a restart and
uses Recorder to avoid reimporting confirmed intervals.
