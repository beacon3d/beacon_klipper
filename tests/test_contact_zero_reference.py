"""zero_reference_position must be the same bed coordinate for every probe method.

Runs beacon.py against a Kalico checkout, reusing the printer stubs from Kalico's own tests.
Only the hardware is replaced: a fake sensor reads a synthetic bed at the place the nozzle
(contact) or the coil (proximity) really is.

    pip install pytest numpy cffi greenlet jinja2 pyserial python-can
    KALICO=/path/to/kalico pytest tests
"""

import configparser
import importlib
import importlib.util
import multiprocessing
import os
import pathlib
import sys
import time
from types import SimpleNamespace

import pytest

KALICO = os.environ.get("KALICO")
if KALICO is None:
    pytest.skip("set KALICO to a Kalico checkout", allow_module_level=True)
sys.path[:0] = [KALICO, os.path.join(KALICO, "test")]

import test_axis_twist_compensation as stubs  # noqa: E402
from klippy.configfile import ConfigWrapper  # noqa: E402
from klippy.extras import bed_mesh, manual_probe  # noqa: E402

# beacon.py imports these by their top-level names.
for name in ["chelper", "clocksync", "configfile", "mcu", "msgproto", "pins"]:
    sys.modules.setdefault(name, importlib.import_module("klippy." + name))
spec = importlib.util.spec_from_file_location(
    "klippy.extras.beacon", pathlib.Path(__file__).parent.parent / "beacon.py"
)
beacon = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = beacon
spec.loader.exec_module(beacon)
# Mesh processing starts a child process from a closure, which only works with fork.
multiprocessing.set_start_method("fork", force=True)

REF = (175.0, 175.0)
OFFSET = (-20.0, 30.0)
# Scans use samples up to 1mm away from a node, and the bed slopes about 1um/mm.
TOLERANCE = 5e-4
MESH = dict(
    MESH_MIN="85,130", MESH_MAX="265,220", PROBE_COUNT="7,7", HORIZONTAL_MOVE_Z="5"
)


def bed(x, y):
    """Different at every candidate reference point, so using the wrong one shows."""
    dx, dy = x - REF[0], y - REF[1]
    return -0.0027 - 0.0004 * dx - 0.001 * dy + 2e-6 * dx * dy


class Toolhead(stubs.Toolhead):
    on_move = None

    def manual_move(self, coords, speed):
        start = list(self.position)
        super().manual_move(coords, speed)
        if self.on_move:
            self.on_move(start, list(self.position))


class Rig:
    def __init__(self):
        self.contacts = []
        self.printer = printer = stubs.Printer()
        self.toolhead = printer.objects["toolhead"] = Toolhead()
        printer.objects["gcode_move"] = SimpleNamespace(
            reset_last_position=lambda: None,
            set_move_transform=lambda *a, **k: None,
        )
        printer.objects["webhooks"] = SimpleNamespace(
            register_endpoint=lambda *a, **k: None
        )
        parser = configparser.RawConfigParser()
        parser.read_dict(
            {
                "printer": {"kinematics": "corexy"},
                "stepper_z": {"position_min": "-2"},
                "manual_probe": {},
                "beacon": {"mesh_main_direction": "x"},
                "bed_mesh": {
                    "mesh_min": "30, 30",
                    "mesh_max": "320, 320",
                    "probe_count": "30, 30",
                    "algorithm": "bicubic",
                    "zero_reference_position": "%s, %s" % REF,
                },
            }
        )

        def section(name):
            return ConfigWrapper(printer, parser, {}, name)

        printer.objects["manual_probe"] = manual_probe.ManualProbe(
            section("manual_probe")
        )
        self.bed_mesh = bed_mesh.load_config(section("bed_mesh"))
        printer.objects["bed_mesh"] = self.bed_mesh
        self._create_beacon(section)

    def _create_beacon(self, section):
        b = beacon.BeaconProbe.__new__(beacon.BeaconProbe)
        b.printer, b.gcode = self.printer, self.printer.objects["gcode"]
        b.reactor = SimpleNamespace(
            monotonic=lambda: 0.0, pause=lambda t: time.sleep(0.01) or t
        )
        b.toolhead = self.toolhead
        b.id = SimpleNamespace(is_unnamed=lambda: True, name=None)
        b.x_offset, b.y_offset = OFFSET
        b.trigger_distance, b.backlash_comp = 2.0, 0.5
        b.speed, b.lift_speed = 5.0, 5.0
        b.autocal_speed, b.autocal_max_speed = 3.0, 10.0
        b.autocal_sample_count, b.autocal_retract_dist = 1, 2.0
        b.autocal_tolerance, b.autocal_max_retries = 0.008, 3
        b.default_probe_method = b._current_probe = "proximity"
        b.model = object()
        b.mcu_probe = SimpleNamespace(get_steppers=lambda: [])
        b.mcu_contact_probe = SimpleNamespace(
            get_steppers=lambda: [], activate_gcode=None, deactivate_gcode=None
        )
        b.compat_template_run_gcode = lambda *a: None
        b._start_streaming = b._stop_streaming = lambda: None
        self._fake_sensor(b)
        b._register_probe(section("beacon"), b.id, True)
        b.mesh_helper = beacon.BeaconMeshHelper(
            b, section("beacon"), section("bed_mesh")
        )
        b.mesh_helper.overscan = 5.0

    def _fake_sensor(self, b):
        callbacks = {}

        def coil_z(pos):
            return bed(pos[0] + OFFSET[0], pos[1] + OFFSET[1])

        def probe_contact(speed, gcmd, uncompensated=False):
            x, y = self.toolhead.get_position()[:2]
            self.contacts.append((x, y))
            self.toolhead.position[2] = bed(x, y)
            return self.toolhead.get_position()[:3]

        def probe_proximity(speed, gcmd, allow_faulty=False, uncompensated=False):
            pos = self.toolhead.get_position()
            return [pos[0], pos[1], coil_z(pos) + b.trigger_distance]

        def sample(pos):
            return {"pos": pos[:3], "dist": pos[2] - coil_z(pos)}

        def on_move(start, end):
            if not callbacks:
                return
            steps = max(1, int(max(abs(end[i] - start[i]) for i in (0, 1)) / 0.25))
            for s in range(1, steps + 1):
                pos = [start[i] + (end[i] - start[i]) * s / steps for i in range(3)]
                for cb in callbacks.values():
                    cb(sample(pos))

        class StreamingSession:
            def __init__(self, cb, completion_callback=None, latency=None):
                callbacks[self] = cb

            def stop(self):
                del callbacks[self]

            def __enter__(self):
                return self

            def __exit__(self, *exc):
                self.stop()

        def sample_sync(skip=0, count=1):
            samples = [sample(self.toolhead.get_position()) for _ in range(count)]
            return samples[0] if count == 1 else samples

        self.toolhead.on_move = on_move
        b.streaming_session = StreamingSession
        b._sample_printtime_sync = sample_sync
        b._probe_contact, b._probe = probe_contact, probe_proximity

    def calibrate(self, **params):
        gcode = self.printer.objects["gcode"]
        gcode.commands["BED_MESH_CALIBRATE"](
            gcode.create_gcode_command(
                "BED_MESH_CALIBRATE",
                " ".join(
                    ["BED_MESH_CALIBRATE"] + ["%s=%s" % i for i in params.items()]
                ),
                params,
            )
        )
        return self.bed_mesh.get_mesh()


def assert_zeroed_at_reference(mesh):
    """Every node must hold the bed height relative to the reference point."""
    p = mesh.get_mesh_params()
    dx = (p["max_x"] - p["min_x"]) / (p["x_count"] - 1)
    dy = (p["max_y"] - p["min_y"]) / (p["y_count"] - 1)
    for j, row in enumerate(mesh.get_probed_matrix()):
        want = [
            bed(p["min_x"] + i * dx, p["min_y"] + j * dy) - bed(*REF)
            for i in range(len(row))
        ]
        assert row == pytest.approx(want, abs=TOLERANCE)


@pytest.mark.parametrize(
    "params",
    [
        dict(PROBE_METHOD="contact"),
        dict(PROBE="beacon_contact"),
        dict(PROBE_METHOD="proximity", METHOD="automatic"),
        dict(PROBE_METHOD="proximity"),
    ],
    ids=["contact", "contact-by-probe-name", "proximity-points", "proximity-scan"],
)
def test_reference_inside_mesh(params):
    assert_zeroed_at_reference(Rig().calibrate(**MESH, **params))


def test_contact_reference_outside_mesh():
    rig = Rig()
    mesh = rig.calibrate(
        PROBE_METHOD="contact", **dict(MESH, MESH_MIN="85,40", MESH_MAX="265,130")
    )
    # The 49 mesh points, then one extra contact with the nozzle at the reference.
    assert len(rig.contacts) == 50
    assert rig.contacts[-1] == REF
    assert_zeroed_at_reference(mesh)


def test_scan_after_contact_mesh():
    rig = Rig()
    rig.calibrate(PROBE_METHOD="contact", **MESH)
    assert_zeroed_at_reference(rig.calibrate(**MESH))
