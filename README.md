# mmgetpdisktopology_parallel

A parallelized replacement for IBM Spectrum Scale's `mmgetpdisktopology` command,
written as a drop-in Python reimplementation of the original serial topology
discovery process used on ESS 3200/3500 hardware.

---

## Background

IBM Spectrum Scale ESS (Elastic Storage Server) units — the 3200 and 3500 in
particular — use a topology discovery process to enumerate all attached storage
devices: SAS HDDs, SSDs, and their multipath configurations. On a fully populated
ESS with hundreds of drives, this process can take many minutes because the
original implementation issues SCSI inquiry commands serially, one device at a time.

The original call chain looks roughly like this:

```
mmgetpdisktopology
    └── for each sg device (serial loop — the bottleneck)
            └── tsgetscsiinfo /dev/sgN
                    └── scsi_vpd_inquiry() kernel call
                            ├── VPD page 0x80  (unit serial number)
                            ├── VPD page 0x83  (device ID / NAA WWN / SAS address)
                            └── vendor-specific pages
```

Each SCSI inquiry blocks while waiting for the hardware to respond. With 400+
drives across multiple SAS enclosures and Mellanox/Broadcom HBAs, the wall-clock
time adds up fast — even though the CPU sits nearly idle the entire time.

Since ESS nodes typically have 48+ cores, and since SCSI inquiry is almost
entirely I/O wait rather than CPU work, this is an ideal candidate for
parallelization using Python's `ThreadPoolExecutor`.

This project was developed through analysis of IBM Spectrum Scale internal notes,
`tsgetscsiinfo` output format documentation, and ESS topology stanza files. The
author worked on `mmvdisk` recovery group implementation at IBM and identified this
performance opportunity while working with the ESS 3200/3500 hardware.

---

## How it works

### The key insight

Because SCSI inquiry is I/O bound (the thread blocks waiting for hardware), you
can run far more concurrent workers than you have CPU cores. On a 48-core ESS node,
128 worker threads will mostly be sleeping waiting for drive responses — the OS
keeps all cores busy servicing the ones that are ready.

### Two-phase approach

**Phase 1 — SES/enclosure devices (serial per enclosure)**

Enclosure Services (SES) devices — the IOM L and IOM R controllers in each
enclosure — are probed first and carefully. SES controllers can be sensitive to
concurrent commands, so phase 1 serializes per enclosure. This also builds the
enclosure map needed to throttle phase 2 correctly.

**Phase 2 — all drives (parallel)**

Drive devices are probed concurrently using a `ThreadPoolExecutor`. Two semaphores
throttle each worker:

- Per-enclosure semaphore (default: 4 concurrent per IOM) — protects the SES
  controller from being flooded
- Per-HBA semaphore (default: 8 concurrent per host adapter) — respects the HBA
  command queue depth

This gives roughly 20–40× speedup over serial on a fully populated ESS, depending
on drive response time and HBA configuration.

### Output format

The output `.topo` file is identical in format to the original `mmgetpdisktopology`
output — colon-delimited lines matching the `tsgetscsiinfo::HEADER` spec:

```
tsgetscsiinfo::HEADER:version:reserved:reserved:device:deviceType:deviceTypeStr:
addressedLogicalUnit:vendorIdentification:productIdentification:productRevisionLevel:
unitSerialNumber:adapterSerialNumber:fru:SasAddrs:attachedSasAddrs:hostbus:channel:
target:lun:nsdId:enclosureLogicalIdentifier:cardLocation:deviceSlotDescriptors:
deviceSlotSasAddrs:pdiskName:rgName:rgId:daName:isSED
```

The `topsummary` command can read this file exactly as it would read the original.

---

## Requirements

**Linux (primary target):**
- Python 3.6+
- `lsscsi` (preferred) or `sg3_utils` (`sg_scan`, `sg_inq`)
- `sg3_utils` for the `sg_inq` fallback path
- Access to `/sys/class/scsi_host` and `/sys/class/sas_expander` (sysfs)
- Root or appropriate `sg` device permissions

**AIX (secondary target):**
- Python 3.6+
- IBM `tsgetscsiinfo` binary present at `/usr/lpp/mmfs/bin/gems/tsgetscsiinfo`
- Device enumeration via AIX MPIO paths (adaptation needed — see notes below)

**On a live ESS:**
- `/usr/lpp/mmfs/bin/gems/tsgetscsiinfo` present (used automatically if found)
- Falls back to `sg_inq` VPD pages if not found

---

## Installation

```bash
# Clone or copy to the ESS management node
cp mmgetpdisktopology_parallel.py /usr/local/sbin/
chmod +x /usr/local/sbin/mmgetpdisktopology_parallel.py

# Verify sg3_utils is available
which sg_inq || yum install sg3_utils || apt install sg3-utils
```

---

## Usage

```bash
# Basic usage — writes to stdout
mmgetpdisktopology_parallel.py

# Write to a .topo file (matches original mmgetpdisktopology usage)
mmgetpdisktopology_parallel.py /tmp/mynode.topo

# Then summarize with the standard tool
topsummary /tmp/mynode.topo

# Verbose output — shows timing and progress to stderr
mmgetpdisktopology_parallel.py -v /tmp/mynode.topo

# Dry run — enumerate devices only, no SCSI inquiries
mmgetpdisktopology_parallel.py --dry-run

# Serial mode — original behavior, for timing comparison
mmgetpdisktopology_parallel.py --original /tmp/mynode_serial.topo

# Tune worker count and throttle limits
mmgetpdisktopology_parallel.py -w 64 -e 2 -H 4 /tmp/mynode.topo
```

### Options

| Option | Default | Description |
|--------|---------|-------------|
| `-w`, `--workers` | auto | Max parallel worker threads. Default: `min(n_devices, cpu_count×4, 128)` |
| `-e`, `--encl-limit` | 4 | Max concurrent inquiries per enclosure IOM |
| `-H`, `--hba-limit` | 8 | Max concurrent inquiries per HBA host adapter |
| `-t`, `--timeout` | 30 | Per-device inquiry timeout in seconds |
| `-v`, `--verbose` | off | Verbose progress logging to stderr |
| `-n`, `--dry-run` | off | Enumerate devices without running inquiries |
| `--original` | off | Serial mode for comparison timing |

---

## Testing without ESS hardware

### Using scsi_debug (recommended for development)

The Linux `scsi_debug` kernel module creates fake SCSI generic devices with
configurable simulated latency. This lets you benchmark serial vs parallel without
any real hardware:

```bash
# Load the module with 64 fake devices and 10ms simulated latency
sudo modprobe scsi_debug num_tgts=64 delay=10

# Verify devices were created
lsscsi | grep scsi_debug

# Run parallel version and time it
time sudo python3 mmgetpdisktopology_parallel.py -v /tmp/test.topo

# Compare with serial mode
time sudo python3 mmgetpdisktopology_parallel.py --original -v /tmp/test_serial.topo

# Clean up
sudo modprobe -r scsi_debug
```

Increase `num_tgts` to simulate a more populated ESS. Increase `delay` to simulate
slower SAS drives. With `num_tgts=400 delay=20` you will see dramatic speedup.

### On any Linux box with a SAS HBA

Even a single HBA with a handful of drives will validate the full code path
including real SCSI inquiry, sysfs enumeration, and enclosure detection. The
parallelization benefit scales with drive count but the correctness can be verified
with as few as 4 drives.

---

## Tuning guidance

### Worker count

The default auto calculation (`min(n_devices, cpu_count×4, 128)`) is conservative
and safe for live systems. On a freshly delivered ESS with nothing else running,
you can push workers higher:

```bash
# Aggressive — fresh system only
mmgetpdisktopology_parallel.py -w 256 /tmp/mynode.topo
```

### Enclosure limit (`-e`)

Controls how many drives in the same enclosure are queried simultaneously. The
right value depends on the IOM firmware and SAS expander in use. Start at 4
(default) and increase if you observe no errors and want more speed. Reduce to 2
if you see SES query timeouts.

### HBA limit (`-H`)

Controls concurrent commands per Broadcom 9500 / Mellanox HBA host. The 9500's
effective queue depth depends on firmware configuration. Default of 8 is
conservative. The `can_queue` value in `/sys/class/scsi_host/hostN/` shows the
driver-reported maximum.

```bash
# Check HBA queue depth for all hosts
cat /sys/class/scsi_host/host*/can_queue
```

---

## Architecture notes

### Why threads and not processes?

SCSI inquiry is I/O bound — the GIL is not the bottleneck. `ThreadPoolExecutor`
gives us cheap concurrency without the overhead of `ProcessPoolExecutor` and
without the complexity of shared memory for result collection. The threads spend
almost all their time blocked on `ioctl()` waiting for hardware, so the GIL is
released constantly.

### Why two semaphores per worker?

A single global semaphore would limit total concurrency but not protect individual
enclosure controllers. An enclosure IOM can be overwhelmed by too many simultaneous
SES queries even if the total system load is modest. Two semaphores let us express
both constraints independently:

- Per-enclosure: protects the IOM SES controller
- Per-HBA: respects the Broadcom 9500 command queue

### Enclosure identification

Enclosures are identified via their logical identifier (WWN) read from
`/sys/class/sas_expander/`. This is the same identifier used in the `.topo` file's
`enclosureLogicalIdentifier` field, so the semaphore keys match the output data.

### mmvdisk compatibility

`mmgetpdisktopology` is called by `mmvdisk` during recovery group operations. The
output format is identical to the original so `mmvdisk` will consume it without
modification. The `--original` flag provides a regression baseline for verifying
output equivalence:

```bash
# Verify outputs match (field order should be identical)
diff <(sort /tmp/parallel.topo) <(sort /tmp/serial.topo)
```

---

## Known limitations and future work

- AIX MPIO device enumeration is not yet implemented. The code structure supports
  it — a new `_enumerate_aix_devices()` function would replace the lsscsi/sg_scan
  path and map AIX `/dev/rhdiskN` paths appropriately.

- NVMe-oF (NVMe over RDMA/RoCE) device discovery is not yet implemented. Modern
  ESS 3500 configurations use NVMe-oF with Mellanox ConnectX for the storage
  fabric. NVMe Identify commands replace SCSI inquiry on these paths and require
  a separate discovery controller query before per-namespace enumeration.

- The `tsgetscsiinfo` fallback using `sg_inq` VPD pages produces correct output
  for standard SCSI fields but may miss IBM-specific or FRU fields that
  `tsgetscsiinfo` populates from vendor VPD pages.

---

## Related files

| File | Description |
|------|-------------|
| `mmgetpdisktopology_parallel.py` | Main script (this project) |
| `Claude_discussion_ptopology.markdown` | Design discussion and development notes |

---

## References

- IBM Spectrum Scale documentation: `mmgetpdisktopology`, `mmvdisk`, `topsummary`
- `sg3_utils` documentation: `sg_inq(8)`, `sg_scan(8)`, `sg_ses(8)`
- Linux kernel `scsi_debug` module documentation
- Broadcom 9500 SAS HBA product documentation
- `/usr/lpp/mmfs/data/cst/compSpec-topology.stanza` (on ESS nodes)
- `/usr/lpp/mmfs/data/cst/compSpec-ess3500.stanza` (on ESS nodes)

