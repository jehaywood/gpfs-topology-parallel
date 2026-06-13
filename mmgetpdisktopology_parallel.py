#!/usr/bin/env python3
"""
mmgetpdisktopology_parallel.py
-------------------------------
Parallelized replacement for mmgetpdisktopology.

Original approach (serial):
    for each sg device:
        run tsgetscsiinfo /dev/sgN   <- blocking SCSI inquiry, one at a time

This approach:
    1. Enumerate all sg devices (fast, serial - just reading sysfs/lsscsi)
    2. Group devices by enclosure (using SAS expander topology from sysfs)
    3. Fan out tsgetscsiinfo calls using ThreadPoolExecutor
       - Per-enclosure semaphore: protects SES/IOM controllers from flooding
       - Per-HBA semaphore: respects HBA queue depth
       - Global worker pool: tunable, defaults to min(cpu_count*4, 128)
    4. Collect results thread-safely, sort to match original output order
    5. Write colon-delimited .topo file identical in format to original

Output format (colon-delimited, matches tsgetscsiinfo::HEADER spec):
    tsgetscsiinfo::0:1:::<device>:<deviceType>:<deviceTypeStr>:
    <addressedLogicalUnit>:<vendorId>:<productId>:<revision>:
    <unitSerialNumber>:<adapterSerialNumber>:<fru>:<SasAddrs>:
    <attachedSasAddrs>:<hostbus>:<channel>:<target>:<lun>:
    <nsdId>:<enclosureLogicalIdentifier>:<cardLocation>:
    <deviceSlotDescriptors>:<deviceSlotSasAddrs>:<pdiskName>:
    <rgName>:<rgId>:<daName>:<isSED>:...

Usage:
    mmgetpdisktopology_parallel.py [options] [outputfile]

    Options:
      -w, --workers N        Max parallel workers (default: auto)
      -e, --encl-limit N     Max concurrent inquiries per enclosure (default: 4)
      -H, --hba-limit N      Max concurrent inquiries per HBA host (default: 8)
      -t, --timeout N        Per-device inquiry timeout in seconds (default: 30)
      -v, --verbose          Verbose logging to stderr
      -n, --dry-run          Enumerate devices but don't run inquiries
      --original             Fall back to serial behavior (for comparison/testing)

Author: Based on IBM Spectrum Scale ESS topology discovery
        Parallelization approach by J. Haywood
"""

import argparse
import logging
import os
import re
import subprocess
import sys
import threading
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, List, Optional, Tuple

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

TSGETSCSIINFO_CMD   = "/usr/lpp/mmfs/bin/gems/tsgetscsiinfo"
LSSCSI_CMD          = "lsscsi"
SG_SCAN_CMD         = "sg_scan"
SG_INQ_CMD          = "sg_inq"
SYSFS_SCSI_HOST     = "/sys/class/scsi_host"
SYSFS_SAS_EXPANDER  = "/sys/class/sas_expander"

# Output header - matches tsgetscsiinfo HEADER format exactly
TOPO_HEADER = (
    "tsgetscsiinfo::HEADER:version:reserved:reserved:"
    "device:deviceType:deviceTypeStr:addressedLogicalUnit:"
    "vendorIdentification:productIdentification:productRevisionLevel:"
    "unitSerialNumber:adapterSerialNumber:fru:SasAddrs:attachedSasAddrs:"
    "hostbus:channel:target:lun:nsdId:enclosureLogicalIdentifier:"
    "cardLocation:deviceSlotDescriptors:deviceSlotSasAddrs:"
    "pdiskName:rgName:rgId:daName:isSED"
)

# Default throttle limits - conservative for live systems
DEFAULT_WORKERS         = None   # None = auto (min(cpu_count*4, 128))
DEFAULT_ENCL_LIMIT      = 4      # concurrent inquiries per enclosure IOM
DEFAULT_HBA_LIMIT       = 8      # concurrent inquiries per HBA host
DEFAULT_TIMEOUT         = 30     # seconds per device inquiry

# ---------------------------------------------------------------------------
# Data structures
# ---------------------------------------------------------------------------

@dataclass
class ScsiDevice:
    """Represents one SCSI/SAS device found during enumeration."""
    sg_dev:     str             # e.g. /dev/sg42
    sd_dev:     str = ""        # e.g. /dev/sdbf (block device if present)
    hctl:       str = ""        # H:C:T:L string e.g. "1:0:14:0"
    host_id:    int = -1        # HBA host number
    encl_id:    str = ""        # Enclosure logical identifier (WWN or serial)
    slot:       str = ""        # Physical slot in enclosure
    sas_addr:   str = ""        # SAS address of device
    is_ses:     bool = False    # True if this is an enclosure services device

@dataclass
class TopoResult:
    """Result from one tsgetscsiinfo invocation."""
    sg_dev:     str
    output:     str = ""        # Raw colon-delimited output line
    error:      str = ""
    elapsed:    float = 0.0
    success:    bool = False

@dataclass 
class TopologyState:
    """Shared state across worker threads - all access must be lock-protected."""
    results:        List[TopoResult] = field(default_factory=list)
    results_lock:   threading.Lock = field(default_factory=threading.Lock)
    encl_sems:      Dict[str, threading.Semaphore] = field(default_factory=dict)
    hba_sems:       Dict[int, threading.Semaphore] = field(default_factory=dict)
    encl_sems_lock: threading.Lock = field(default_factory=threading.Lock)

# ---------------------------------------------------------------------------
# Device enumeration
# ---------------------------------------------------------------------------

def enumerate_sg_devices(verbose: bool = False) -> List[ScsiDevice]:
    """
    Enumerate all SCSI generic devices using lsscsi + sysfs.
    This is fast and serial - we're just reading kernel data structures,
    not issuing any SCSI commands yet.
    
    Returns list of ScsiDevice objects sorted by sg device number.
    """
    devices = []
    
    # Primary: use lsscsi --generic to get sg mappings
    # lsscsi output format: [H:C:T:L] <type> <vendor> <model> <rev> <sg_dev>
    try:
        result = subprocess.run(
            [LSSCSI_CMD, "--generic", "--long"],
            capture_output=True, text=True, timeout=30
        )
        if result.returncode == 0:
            devices = _parse_lsscsi_output(result.stdout, verbose)
        else:
            logging.warning("lsscsi failed, falling back to sg_scan")
            devices = _enumerate_via_sg_scan(verbose)
    except (subprocess.TimeoutExpired, FileNotFoundError):
        logging.warning("lsscsi not available, using sg_scan")
        devices = _enumerate_via_sg_scan(verbose)

    # Augment with sysfs enclosure/slot info
    _augment_from_sysfs(devices, verbose)
    
    if verbose:
        logging.info(f"Enumerated {len(devices)} SCSI devices "
                     f"({sum(1 for d in devices if d.is_ses)} enclosure services, "
                     f"{sum(1 for d in devices if not d.is_ses)} drives)")
    
    return devices


def _parse_lsscsi_output(output: str, verbose: bool) -> List[ScsiDevice]:
    """Parse lsscsi --generic --long output into ScsiDevice list."""
    devices = []
    # Pattern: [H:C:T:L]  type  vendor  model  rev  /dev/sdX  /dev/sgN
    pattern = re.compile(
        r'\[(\d+:\d+:\d+:\d+)\]\s+(\S+)\s+.*?(/dev/sg\d+)'
    )
    for line in output.splitlines():
        m = pattern.search(line)
        if not m:
            continue
        hctl, dev_type, sg_dev = m.group(1), m.group(2), m.group(3)
        host_id = int(hctl.split(':')[0])
        
        # Extract block device if present (/dev/sdX before /dev/sgN)
        sd_match = re.search(r'(/dev/sd\w+)', line)
        sd_dev = sd_match.group(1) if sd_match else ""
        
        is_ses = dev_type.lower() in ('enclosu', 'enclosure', 'ses')
        
        devices.append(ScsiDevice(
            sg_dev=sg_dev,
            sd_dev=sd_dev,
            hctl=hctl,
            host_id=host_id,
            is_ses=is_ses,
        ))
    return sorted(devices, key=lambda d: _sg_sort_key(d.sg_dev))


def _enumerate_via_sg_scan(verbose: bool) -> List[ScsiDevice]:
    """Fallback: use sg_scan to find devices."""
    devices = []
    try:
        result = subprocess.run(
            [SG_SCAN_CMD, "-i"],
            capture_output=True, text=True, timeout=30
        )
        for line in result.stdout.splitlines():
            m = re.match(r'(/dev/sg\d+)', line)
            if m:
                devices.append(ScsiDevice(sg_dev=m.group(1)))
    except (subprocess.TimeoutExpired, FileNotFoundError) as e:
        logging.error(f"sg_scan failed: {e}")
    return sorted(devices, key=lambda d: _sg_sort_key(d.sg_dev))


def _augment_from_sysfs(devices: List[ScsiDevice], verbose: bool):
    """
    Read sysfs SAS expander topology to map devices to enclosures.
    This lets us build per-enclosure semaphores accurately.
    
    /sys/class/sas_expander/expander-H:N -> enclosure WWN, attached devices
    """
    # Build map: host_id -> enclosure_id from expander paths
    host_to_encl: Dict[int, str] = {}
    
    expander_path = Path(SYSFS_SAS_EXPANDER)
    if not expander_path.exists():
        if verbose:
            logging.debug("No SAS expanders found in sysfs - single HBA or direct attach?")
        # Fall back: use host_id as enclosure proxy
        for dev in devices:
            if dev.host_id >= 0:
                dev.encl_id = f"host{dev.host_id}"
        return

    for expander in expander_path.iterdir():
        try:
            # Read enclosure logical identifier (WWN)
            encl_id_file = expander / "enclosure_logical_identifier"
            if encl_id_file.exists():
                encl_id = encl_id_file.read_text().strip()
            else:
                encl_id = expander.name  # use expander name as fallback
            
            # Parse host from expander name (expander-H:N)
            m = re.match(r'expander-(\d+):', expander.name)
            if m:
                host_id = int(m.group(1))
                host_to_encl[host_id] = encl_id
                if verbose:
                    logging.debug(f"  HBA host{host_id} -> enclosure {encl_id}")
        except (PermissionError, OSError):
            pass

    # Assign enclosure IDs to devices
    for dev in devices:
        if dev.host_id in host_to_encl:
            dev.encl_id = host_to_encl[dev.host_id]
        elif dev.host_id >= 0:
            dev.encl_id = f"host{dev.host_id}"
        else:
            dev.encl_id = "unknown"


def _sg_sort_key(sg_dev: str) -> int:
    """Sort /dev/sgN by numeric N for stable output ordering."""
    m = re.search(r'(\d+)$', sg_dev)
    return int(m.group(1)) if m else 0

# ---------------------------------------------------------------------------
# SCSI inquiry - the part we're parallelizing
# ---------------------------------------------------------------------------

def probe_device(
    device: ScsiDevice,
    state: TopologyState,
    timeout: int,
    encl_limit: int,
    hba_limit: int,
    verbose: bool,
) -> TopoResult:
    """
    Run tsgetscsiinfo (or sg_inq fallback) on one device.
    
    Throttling strategy:
    - Acquire per-enclosure semaphore first (protects IOM/SES controller)
    - Then acquire per-HBA semaphore (respects HBA queue depth)
    - Run inquiry
    - Release both semaphores
    
    This is the function that gets called in parallel by the thread pool.
    """
    result = TopoResult(sg_dev=device.sg_dev)
    start = time.monotonic()

    # Get or create enclosure semaphore
    with state.encl_sems_lock:
        if device.encl_id not in state.encl_sems:
            state.encl_sems[device.encl_id] = threading.Semaphore(encl_limit)
        encl_sem = state.encl_sems[device.encl_id]
        
        if device.host_id not in state.hba_sems:
            state.hba_sems[device.host_id] = threading.Semaphore(hba_limit)
        hba_sem = state.hba_sems[device.host_id]

    # Acquire throttle semaphores - enclosure first, then HBA
    encl_sem.acquire()
    hba_sem.acquire()
    try:
        if verbose:
            logging.debug(f"  Probing {device.sg_dev} "
                         f"(encl={device.encl_id}, host={device.host_id})")

        # Try tsgetscsiinfo first (IBM native), fall back to sg_inq
        if Path(TSGETSCSIINFO_CMD).exists():
            output = _run_tsgetscsiinfo(device, timeout)
        else:
            output = _run_sg_inq_fallback(device, timeout)

        result.output  = output
        result.success = bool(output)
        result.elapsed = time.monotonic() - start

    except subprocess.TimeoutExpired:
        result.error   = f"TIMEOUT after {timeout}s"
        result.elapsed = timeout
        logging.warning(f"Timeout probing {device.sg_dev}")
    except Exception as e:
        result.error   = str(e)
        result.elapsed = time.monotonic() - start
        logging.error(f"Error probing {device.sg_dev}: {e}")
    finally:
        hba_sem.release()
        encl_sem.release()

    return result


def _run_tsgetscsiinfo(device: ScsiDevice, timeout: int) -> str:
    """Run IBM's tsgetscsiinfo on a device and return its output line."""
    cmd = [TSGETSCSIINFO_CMD, device.sg_dev]
    result = subprocess.run(
        cmd, capture_output=True, text=True, timeout=timeout
    )
    return result.stdout.strip()


def _run_sg_inq_fallback(device: ScsiDevice, timeout: int) -> str:
    """
    Fallback when tsgetscsiinfo isn't available.
    Build a tsgetscsiinfo-compatible output line from sg_inq VPD pages.
    
    VPD pages queried:
      0x80 - Unit Serial Number
      0x83 - Device Identification (NAA WWN / SAS address)
      Standard INQUIRY - vendor, model, revision
    """
    def sg_vpd(dev, page_hex):
        r = subprocess.run(
            [SG_INQ_CMD, "--vpd", f"--page={page_hex}", dev],
            capture_output=True, text=True, timeout=timeout
        )
        return r.stdout if r.returncode == 0 else ""

    def sg_std(dev):
        r = subprocess.run(
            [SG_INQ_CMD, dev],
            capture_output=True, text=True, timeout=timeout
        )
        return r.stdout if r.returncode == 0 else ""

    std_out   = sg_std(device.sg_dev)
    vpd_80    = sg_vpd(device.sg_dev, "0x80")
    vpd_83    = sg_vpd(device.sg_dev, "0x83")

    # Parse standard inquiry
    vendor  = _extract(std_out, r'Vendor identification:\s*(\S+)')
    product = _extract(std_out, r'Product identification:\s*(.+)')
    rev     = _extract(std_out, r'Product revision level:\s*(\S+)')
    
    # Parse serial (VPD 0x80)
    serial  = _extract(vpd_80,  r'Unit serial number:\s*(\S+)')
    
    # Parse SAS address / NAA WWN (VPD 0x83)
    sas_addr = _extract(vpd_83, r'(?:NAA|naa)[^:]*:\s*(\S+)')
    if not sas_addr:
        sas_addr = _extract(vpd_83, r'(?:SAS address|sas address):\s*(\S+)')

    # Determine device type
    dev_type    = "1" if device.is_ses else "0"
    dev_type_str = "enclosure" if device.is_ses else "disk"

    # Build colon-delimited output matching tsgetscsiinfo format
    hctl_parts = device.hctl.split(':') if ':' in device.hctl else ['', '', '', '']
    hostbus, channel, target, lun = (hctl_parts + ['', '', '', ''])[:4]

    fields = [
        "tsgetscsiinfo", "", "0", "1", "", "",
        device.sg_dev,          # device
        dev_type,               # deviceType
        dev_type_str,           # deviceTypeStr
        lun,                    # addressedLogicalUnit
        vendor.strip(),         # vendorIdentification
        product.strip(),        # productIdentification
        rev.strip(),            # productRevisionLevel
        serial.strip(),         # unitSerialNumber
        "",                     # adapterSerialNumber
        "",                     # fru
        sas_addr,               # SasAddrs
        "",                     # attachedSasAddrs
        hostbus,                # hostbus
        channel,                # channel
        target,                 # target
        lun,                    # lun
        "",                     # nsdId
        device.encl_id,         # enclosureLogicalIdentifier
        device.slot,            # cardLocation
        "",                     # deviceSlotDescriptors
        "",                     # deviceSlotSasAddrs
        "",                     # pdiskName
        "",                     # rgName
        "",                     # rgId
        "",                     # daName
        "0",                    # isSED
    ]
    return ":".join(fields)


def _extract(text: str, pattern: str) -> str:
    """Extract first regex group from text, return empty string if no match."""
    m = re.search(pattern, text, re.IGNORECASE)
    return m.group(1) if m else ""

# ---------------------------------------------------------------------------
# Parallel orchestration - the heart of the improvement
# ---------------------------------------------------------------------------

def run_parallel_topology(
    devices:    List[ScsiDevice],
    workers:    Optional[int],
    encl_limit: int,
    hba_limit:  int,
    timeout:    int,
    verbose:    bool,
) -> List[TopoResult]:
    """
    Fan out device probes across a thread pool.
    
    Worker count rationale:
      - This is I/O bound work (waiting for SCSI inquiry responses)
      - We want many more threads than CPU cores
      - But we throttle via per-enclosure and per-HBA semaphores
      - Default: min(len(devices), cpu_count * 4, 128)
      
    On a fresh ESS with 48 cores and 400 drives:
      - Default workers: min(400, 192, 128) = 128
      - Per-enclosure limit: 4 concurrent per IOM
      - Per-HBA limit: 8 concurrent per host adapter
      - Expected speedup: roughly 20-40x over serial
    """
    if workers is None:
        cpu_count = os.cpu_count() or 8
        workers = min(len(devices), cpu_count * 4, 128)

    state = TopologyState()
    results = []

    # Separate enclosure services devices from drives
    # SES devices get probed first, serially, to build enclosure map
    ses_devices   = [d for d in devices if d.is_ses]
    drive_devices = [d for d in devices if not d.is_ses]

    logging.info(f"Topology discovery: {len(devices)} devices total "
                 f"({len(ses_devices)} enclosures, {len(drive_devices)} drives), "
                 f"{workers} workers, "
                 f"encl_limit={encl_limit}, hba_limit={hba_limit}")

    t_start = time.monotonic()

    # Phase 1: Probe enclosure services devices first (fast, few of them)
    # These establish the enclosure context for Phase 2
    if ses_devices:
        logging.info(f"Phase 1: Probing {len(ses_devices)} enclosure services devices...")
        with ThreadPoolExecutor(max_workers=min(len(ses_devices), workers)) as pool:
            futures = {
                pool.submit(
                    probe_device, dev, state, timeout,
                    1,          # SES devices: serialized per enclosure
                    hba_limit, verbose
                ): dev for dev in ses_devices
            }
            for future in as_completed(futures):
                result = future.result()
                results.append(result)
                if verbose and result.success:
                    logging.debug(f"  SES {result.sg_dev}: {result.elapsed:.2f}s")

    t_phase1 = time.monotonic()
    logging.info(f"Phase 1 complete in {t_phase1 - t_start:.2f}s")

    # Phase 2: Probe all drives in parallel
    # Per-enclosure and per-HBA semaphores throttle concurrency
    if drive_devices:
        logging.info(f"Phase 2: Probing {len(drive_devices)} drives "
                     f"with {workers} parallel workers...")
        completed = 0
        with ThreadPoolExecutor(max_workers=workers) as pool:
            futures = {
                pool.submit(
                    probe_device, dev, state, timeout,
                    encl_limit, hba_limit, verbose
                ): dev for dev in drive_devices
            }
            for future in as_completed(futures):
                result = future.result()
                results.append(result)
                completed += 1
                if completed % 50 == 0:
                    pct = completed / len(drive_devices) * 100
                    elapsed = time.monotonic() - t_phase1
                    rate = completed / elapsed if elapsed > 0 else 0
                    eta = (len(drive_devices) - completed) / rate if rate > 0 else 0
                    logging.info(f"  Progress: {completed}/{len(drive_devices)} "
                                 f"({pct:.0f}%) "
                                 f"{rate:.1f} drives/sec, "
                                 f"ETA {eta:.0f}s")

    t_end = time.monotonic()
    total = t_end - t_start
    successful = sum(1 for r in results if r.success)
    failed = len(results) - successful

    logging.info(
        f"Topology complete: {successful} succeeded, {failed} failed, "
        f"total time {total:.2f}s "
        f"(vs ~{len(devices) * 2:.0f}s serial estimate)"
    )

    # Sort results to match original sg device order for deterministic output
    results.sort(key=lambda r: _sg_sort_key(r.sg_dev))
    return results


def run_serial_topology(
    devices:  List[ScsiDevice],
    timeout:  int,
    verbose:  bool,
) -> List[TopoResult]:
    """
    Original serial behavior - for comparison/regression testing.
    """
    state = TopologyState()
    results = []
    logging.info(f"Serial mode: probing {len(devices)} devices one at a time...")
    for i, dev in enumerate(devices):
        result = probe_device(dev, state, timeout, 1, 1, verbose)
        results.append(result)
        if verbose:
            logging.debug(f"  [{i+1}/{len(devices)}] {dev.sg_dev}: {result.elapsed:.2f}s")
    return results

# ---------------------------------------------------------------------------
# Output
# ---------------------------------------------------------------------------

def write_topology_file(
    results:     List[TopoResult],
    output_path: str,
    verbose:     bool,
):
    """
    Write .topo file in the exact format mmgetpdisktopology produces.
    Format matches tsgetscsiinfo::HEADER spec.
    """
    lines = [TOPO_HEADER]
    for result in results:
        if result.success and result.output:
            lines.append(result.output)
        elif result.error:
            # Include failed devices as commented lines for diagnostics
            lines.append(f"# ERROR {result.sg_dev}: {result.error}")

    content = "\n".join(lines) + "\n"

    if output_path == "-":
        sys.stdout.write(content)
    else:
        Path(output_path).write_text(content)
        if verbose:
            logging.info(f"Topology written to {output_path} "
                         f"({len(lines)-1} device entries)")

# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description="Parallelized mmgetpdisktopology replacement",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=__doc__,
    )
    p.add_argument(
        "output", nargs="?", default="-",
        help="Output file path (default: stdout, use - for stdout)"
    )
    p.add_argument(
        "-w", "--workers", type=int, default=None,
        help=f"Max parallel workers (default: auto, min(ndevices, ncpus*4, 128))"
    )
    p.add_argument(
        "-e", "--encl-limit", type=int, default=DEFAULT_ENCL_LIMIT,
        help=f"Max concurrent inquiries per enclosure (default: {DEFAULT_ENCL_LIMIT})"
    )
    p.add_argument(
        "-H", "--hba-limit", type=int, default=DEFAULT_HBA_LIMIT,
        help=f"Max concurrent inquiries per HBA host (default: {DEFAULT_HBA_LIMIT})"
    )
    p.add_argument(
        "-t", "--timeout", type=int, default=DEFAULT_TIMEOUT,
        help=f"Per-device inquiry timeout seconds (default: {DEFAULT_TIMEOUT})"
    )
    p.add_argument(
        "-v", "--verbose", action="store_true",
        help="Verbose logging to stderr"
    )
    p.add_argument(
        "-n", "--dry-run", action="store_true",
        help="Enumerate devices but don't run inquiries"
    )
    p.add_argument(
        "--original", action="store_true",
        help="Serial mode (original behavior, for comparison)"
    )
    return p.parse_args()


def main():
    args = parse_args()

    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
        stream=sys.stderr,
    )

    # Step 1: Enumerate devices (fast, serial, no SCSI commands)
    logging.info("Enumerating SCSI devices...")
    devices = enumerate_sg_devices(verbose=args.verbose)

    if not devices:
        logging.error("No SCSI devices found. Check lsscsi/sg_scan availability.")
        sys.exit(1)

    logging.info(f"Found {len(devices)} devices across "
                 f"{len(set(d.host_id for d in devices))} HBA hosts, "
                 f"{len(set(d.encl_id for d in devices))} enclosures")

    if args.dry_run:
        for dev in devices:
            print(f"{dev.sg_dev:12s}  host={dev.host_id}  "
                  f"encl={dev.encl_id:30s}  "
                  f"ses={dev.is_ses}  hctl={dev.hctl}")
        sys.exit(0)

    # Step 2: Run inquiries - parallel or serial
    if args.original:
        results = run_serial_topology(
            devices, args.timeout, args.verbose
        )
    else:
        results = run_parallel_topology(
            devices,
            workers=args.workers,
            encl_limit=args.encl_limit,
            hba_limit=args.hba_limit,
            timeout=args.timeout,
            verbose=args.verbose,
        )

    # Step 3: Write output
    write_topology_file(results, args.output, args.verbose)


if __name__ == "__main__":
    main()
