#!/usr/bin/env python3
"""Capture a timelapse on a Raspberry Pi, with optional resized copies.

Run from the repository directory on a Pi with a connected camera.
On Raspberry Pi OS with APT-installed camera packages, use the system Python.
Pass the destination folder with --out. The script creates it if needed.

    /usr/bin/python3 -E -s pi-camera.py --out "$HOME/photos" --second-width 720

If another launch fails with "numpy.dtype size changed", try the command
above. The error indicates a mismatch between NumPy and a compiled camera
dependency. The -E and -s flags ignore Python environment variables and
per-user packages, respectively.

Full-size JPEGs go in the destination folder. With --second-width 720,
resized copies go in its 720/ subfolder by default.
The default wait after each shot is 60 seconds. Press Ctrl+C to stop.
Use --max-photos 1 for a single-shot test and --help to see all options.

Each capture run appends its timestamp and command to launch-commands.log
in the repository directory.

Picamera2 and libcamera handle capture. Pillow resizes the optional copies.
Check the imports using the same Python you use to run the script.

    /usr/bin/python3 -E -s -c 'import picamera2, libcamera; from PIL import Image'

The repository installer includes these dependencies on Raspberry Pi OS.
Run it from the repository directory.

    bash scripts/install-python-libraries.sh
"""

import argparse
import math
import time
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path

from libs.launch_history import record_launch


EXTENSIONS = {"jpeg": ".jpg", "png": ".png", "dng": ".dng"}


def parse_resolution(text):
    try:
        width, height = map(int, text.lower().split("x"))
        if width > 0 and height > 0:
            return width, height
    except ValueError:
        pass
    raise argparse.ArgumentTypeError("Resolution must be WIDTHxHEIGHT, e.g. 2592x1944")


@contextmanager
def new_image_file(path, *, allow_suffix=False):
    """Reserve a filename without overwriting an earlier capture."""
    candidate = path
    suffix = 2
    while True:
        try:
            with candidate.open("xb"):
                pass
            break
        except FileExistsError:
            if not allow_suffix:
                raise
            candidate = path.with_stem(f"{path.stem}_{suffix}")
            suffix += 1

    try:
        yield candidate
    except BaseException:
        candidate.unlink(missing_ok=True)
        raise


def save_secondary_copy(request, path, width, image_format, quality):
    from PIL import Image

    with request.make_image("main") as image:
        width = min(width, image.width)
        height = max(1, round(image.height * width / image.width))
        size = (width, height)
        with image.resize(size, Image.Resampling.LANCZOS) as resized:
            with resized.convert("RGB") as rgb:
                save_options = {"quality": quality, "optimize": True} if image_format == "jpeg" else {}
                rgb.save(path, **save_options)


def configure_camera(camera, args):
    from libcamera import Transform, controls

    flip = args.rotation == 180
    main = {"size": args.resolution}
    if args.format == "png":
        main["format"] = "RGB888"
    raw = {"size": args.resolution} if args.format == "dng" else None
    config = camera.create_still_configuration(
        main=main, raw=raw, transform=Transform(hflip=flip, vflip=flip)
    )
    camera.configure(config)

    # These values come from the original capture script. The control takes
    # microseconds and the sensor clamps the range to its supported durations.
    settings = {"FrameDurationLimits": (10_000_000, 100_000_000)}
    if args.iso:
        settings["AnalogueGain"] = max(1.0, args.iso / 100.0)
        if "AnalogueGainMode" in camera.camera_controls:
            settings["AnalogueGainMode"] = controls.AnalogueGainModeEnum.Manual
    if args.shutter_us:
        settings["ExposureTime"] = args.shutter_us
        if "ExposureTimeMode" in camera.camera_controls:
            settings["ExposureTimeMode"] = controls.ExposureTimeModeEnum.Manual

    for label, name, value, default in (
        ("AWB", "AwbMode", args.awb, "auto"),
        ("exposure", "AeExposureMode", args.exposure, "normal"),
    ):
        value = value.strip().lower()
        if value != default:
            enum_type = getattr(controls, f"{name}Enum")
            member = next(
                (getattr(enum_type, key) for key in dir(enum_type)
                 if not key.startswith("_") and key.lower() == value),
                None,
            )
            if member is None:
                raise ValueError(f"Unknown {label} mode: {value!r}")
            settings[name] = member

    camera.set_controls(settings)
    if args.format == "jpeg":
        camera.options["quality"] = args.quality
    return settings


def capture_frame(camera, settings, warmup):
    try:
        return camera.capture_request()
    except (RuntimeError, TimeoutError) as error:
        print(f"[warn] Camera capture failed, retrying once: {error}")
        camera.stop()
        time.sleep(0.5)
        camera.set_controls(settings)
        camera.start()
        time.sleep(warmup)
        return camera.capture_request()


def run(args, out_dir, second_dir):
    from picamera2 import Picamera2

    out_dir.mkdir(parents=True, exist_ok=True)
    if second_dir is not None:
        second_dir.mkdir(parents=True, exist_ok=True)
    second_format = args.second_format or ("jpeg" if args.format == "dng" else args.format)

    with Picamera2() as camera:
        settings = configure_camera(camera, args)
        camera.start()
        time.sleep(args.warmup)
        time.sleep(args.start_delay)
        print(f"Saving photos to {out_dir} (Ctrl+C to stop)")

        count = 0
        while args.max_photos is None or count < args.max_photos:
            request = capture_frame(camera, settings, args.warmup)
            try:
                stamp = f"{count + 1:06d}" if args.no_ts else datetime.now().strftime("%Y%m%d_%H%M%S")
                path = out_dir / f"{args.prefix}{stamp}{EXTENSIONS[args.format]}"
                with new_image_file(path, allow_suffix=True) as primary:
                    if args.format == "dng":
                        request.save_dng(str(primary))
                    else:
                        request.save("main", str(primary))
                print(f"Saved {primary}")
                if second_dir is not None:
                    secondary = second_dir / primary.with_suffix(EXTENSIONS[second_format]).name
                    try:
                        with new_image_file(secondary):
                            save_secondary_copy(
                                request, secondary, args.second_width,
                                second_format, args.second_quality,
                            )
                        print(f"Saved {secondary}")
                    except OSError as error:
                        print(f"[warn] Could not save resized copy {secondary}: {error}")
            finally:
                request.release()

            count += 1
            if args.max_photos is None or count < args.max_photos:
                time.sleep(args.interval)


def main():
    parser = argparse.ArgumentParser(description="Capture a Raspberry Pi timelapse.")
    parser.add_argument("--out", required=True, help="Destination directory for captured photos")
    parser.add_argument("--interval", type=float, default=60.0, help="Seconds to wait after each shot")
    parser.add_argument("--prefix", default="img_", help="Filename prefix")
    parser.add_argument("--resolution", type=parse_resolution, default="2592x1944", help="WIDTHxHEIGHT")
    parser.add_argument("--quality", type=int, default=95, help="Primary JPEG quality (1–100)")
    parser.add_argument("--rotation", type=int, choices=(0, 180), default=0, help="Camera rotation in degrees")
    parser.add_argument("--awb", default="auto", help="White balance mode, e.g. auto, Tungsten or Daylight")
    parser.add_argument("--exposure", default="normal", help="Auto-exposure mode, e.g. Normal, Short or Long")
    parser.add_argument("--iso", type=int, default=0, help="Approximate ISO (0 = automatic gain)")
    parser.add_argument("--shutter-us", type=int, default=0, help="Shutter time in microseconds (0 = auto)")
    parser.add_argument("--start-delay", type=float, default=0.0, help="Extra wait before the first shot")
    parser.add_argument("--warmup", type=float, default=1.5, help="Seconds to let the camera settle")
    parser.add_argument("--max-photos", type=int, help="Stop after this many photos")
    parser.add_argument("--no-ts", action="store_true", help="Use a photo index in filenames")
    parser.add_argument("--format", choices=EXTENSIONS, default="jpeg", help="Primary image format")
    parser.add_argument("--second-width", type=int, default=0, help="Resize copies to this width (0 = off)")
    parser.add_argument("--second-subdir", type=Path, default=Path("720"), help="Subfolder for resized copies")
    parser.add_argument("--second-format", choices=("jpeg", "png"), help="Resized format (JPEG for DNG)")
    parser.add_argument("--second-quality", type=int, default=90, help="Resized JPEG quality (1–100)")
    args = parser.parse_args()

    for option, seconds in (
        ("--interval", args.interval), ("--start-delay", args.start_delay), ("--warmup", args.warmup)
    ):
        if not math.isfinite(seconds) or seconds < 0:
            parser.error(f"{option} must be a non-negative number of seconds")
    if args.max_photos is not None and args.max_photos <= 0:
        parser.error("--max-photos must be a positive integer")
    if min(args.second_width, args.iso, args.shutter_us) < 0:
        parser.error("--second-width, --iso and --shutter-us must be non-negative")
    if any(not 1 <= quality <= 100 for quality in (args.quality, args.second_quality)):
        parser.error("--quality and --second-quality must be between 1 and 100")
    if "/" in args.prefix:
        parser.error("--prefix must be a filename prefix")

    if not args.out:
        parser.error("--out must name a destination directory")
    out_dir = Path(args.out).resolve()
    second_dir = None
    if args.second_width:
        second_dir = (out_dir / args.second_subdir).resolve()
        if second_dir == out_dir or not second_dir.is_relative_to(out_dir):
            parser.error("--second-subdir must resolve to a subfolder inside --out")

    try:
        record_launch()
        run(args, out_dir, second_dir)
    except KeyboardInterrupt:
        print("\nCapture stopped.")
    except (OSError, RuntimeError, ValueError) as error:
        parser.exit(1, f"Timelapse failed: {error}\n")


if __name__ == "__main__":
    main()
