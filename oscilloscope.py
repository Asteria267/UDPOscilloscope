"""
╔══════════════════════════════════════════════════════════════════╗
║           UDP OSCILLOSCOPE  ·  Day 21                           ║
║           Real-time sensor streaming over localhost UDP          ║
╠══════════════════════════════════════════════════════════════════╣
║  Architecture:                                                   ║
║    ┌─ SenderThread ──────────────────────────────────────────┐   ║
║    │  sine + noise → struct.pack → socket.sendto (UDP)       │   ║
║    └──────────────────────────────── port 5005 ─────────────►│   ║
║    ┌─ ReceiverThread ────────────────────────────────────────┐   ║
║    │  socket.recvfrom → struct.unpack → RingBuffer.push      │   ║
║    └──────────────────────── feeds ─────────────────────────►│   ║
║    ┌─ MainThread (Oscilloscope) ─────────────────────────────┐   ║
║    │  FuncAnimation → RingBuffer.snapshot → ax.plot          │   ║
║    └─────────────────────────────────────────────────────────┘   ║
╠══════════════════════════════════════════════════════════════════╣
║  Usage:                                                          ║
║    python oscilloscope.py              # clean signal            ║
║    python oscilloscope.py --loss 20    # 20% packet loss         ║
║    python oscilloscope.py --loss 60 --freq 5 --rate 1000         ║
╚══════════════════════════════════════════════════════════════════╝
"""

from __future__ import annotations

import argparse
import collections
import math
import random
import socket
import struct
import threading
import time
from dataclasses import dataclass, field
from typing import Deque, NamedTuple

import matplotlib
matplotlib.use("TkAgg")   # swap to "Qt5Agg" if TkAgg unavailable on your system

import matplotlib.animation as animation
import matplotlib.gridspec as gridspec
import matplotlib.patches as mpatches
import matplotlib.pyplot as plt
import numpy as np

# ─── Packet wire format ───────────────────────────────────────────────────────
#  Bytes  0-1   : magic sentinel  (0xFA CE) – framing guard
#  Bytes  2-5   : seq_num        (uint32, big-endian)
#  Bytes  6-13  : timestamp      (double, big-endian) – seconds since sender start
#  Bytes 14-17  : value          (float,  big-endian) – sensor reading
#
#  Total: 18 bytes.  struct fmt covers bytes 2-17 ("!IdF" = 16 bytes).
MAGIC         = b"\xFA\xCE"
STRUCT_FMT    = "!IdF"          # big-endian: uint32 + double + float
STRUCT_SIZE   = struct.calcsize(STRUCT_FMT)   # 16 bytes
PACKET_BYTES  = len(MAGIC) + STRUCT_SIZE      # 18 bytes total


# ═════════════════════════════════════════════════════════════════════════════
#  CONFIG
# ═════════════════════════════════════════════════════════════════════════════

@dataclass
class Config:
    port:      int   = 5005
    rate:      int   = 500      # packets / second
    freq:      float = 2.0      # sine wave Hz
    loss:      float = 0.0      # simulated drop %
    window:    float = 2.0      # seconds visible on screen
    amplitude: float = 1.0
    noise:     float = 0.12


# ═════════════════════════════════════════════════════════════════════════════
#  RING BUFFER  (thread-safe, zero-copy snapshot)
# ═════════════════════════════════════════════════════════════════════════════

class Sample(NamedTuple):
    t:     float   # timestamp (seconds from sender start)
    value: float


class RingBuffer:
    """
    Lock-protected ring buffer.  The sender thread writes; the animation
    thread reads snapshots.  Sequence-gap counting gives us packet loss
    without any coordination between the two processes.
    """

    def __init__(self, maxlen: int = 50_000) -> None:
        self._buf:  Deque[Sample] = collections.deque(maxlen=maxlen)
        self._lock  = threading.Lock()

        # ── statistics ──
        self.rx       = 0     # packets received
        self.expected = 0     # packets that should have arrived (rx + gaps)
        self.gaps     = 0     # sequence-number holes = dropped packets
        self._last_seq: int = -1

    # ── write side ──────────────────────────────────────────────────────────
    def push(self, seq: int, t: float, value: float) -> None:
        with self._lock:
            if self._last_seq >= 0 and seq > self._last_seq + 1:
                miss           = seq - self._last_seq - 1
                self.gaps     += miss
                self.expected += miss          # account for the holes
            self._last_seq = seq
            self.rx       += 1
            self.expected += 1
            self._buf.append(Sample(t, value))

    # ── read side ────────────────────────────────────────────────────────────
    def snapshot(self, window_s: float) -> tuple[np.ndarray, np.ndarray]:
        """Return (times_relative, values) within the last window_s seconds."""
        with self._lock:
            if not self._buf:
                return np.empty(0), np.empty(0)
            ts  = np.fromiter((s.t     for s in self._buf), dtype=np.float64, count=len(self._buf))
            vs  = np.fromiter((s.value for s in self._buf), dtype=np.float32, count=len(self._buf))
            cut = ts[-1] - window_s
            m   = ts >= cut
            return (ts[m] - ts[m][0], vs[m]) if m.any() else (np.empty(0), np.empty(0))

    @property
    def loss_pct(self) -> float:
        with self._lock:
            return (self.gaps / self.expected * 100) if self.expected else 0.0


# ═════════════════════════════════════════════════════════════════════════════
#  SENDER THREAD
# ═════════════════════════════════════════════════════════════════════════════

def sender_worker(cfg: Config, stop: threading.Event) -> None:
    """
    Generates a sine wave + Gaussian noise, packs each sample into an 18-byte
    UDP frame, and fires it at localhost.  Controlled packet loss is achieved
    by simply *not* calling sendto() for randomly chosen frames while still
    incrementing seq_num — so the receiver's gap detector fires correctly.
    """
    sock    = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    dt      = 1.0 / cfg.rate
    seq     = 0
    t_start = time.perf_counter()
    sent    = dropped = 0

    # Nudge prints to not collide with matplotlib startup
    time.sleep(0.4)
    print(f"  [TX] {cfg.rate} pkt/s · {cfg.freq} Hz sine · loss={cfg.loss:.1f}%")

    deadline = time.perf_counter()

    try:
        while not stop.is_set():
            elapsed = time.perf_counter() - t_start
            sample  = cfg.amplitude * math.sin(2 * math.pi * cfg.freq * elapsed) \
                      + random.gauss(0, cfg.noise)

            if random.random() * 100 >= cfg.loss:
                payload = MAGIC + struct.pack(STRUCT_FMT, seq, elapsed, sample)
                sock.sendto(payload, ("127.0.0.1", cfg.port))
                sent += 1
            else:
                dropped += 1

            seq      += 1
            deadline += dt
            wait      = deadline - time.perf_counter()
            if wait > 0:
                time.sleep(wait)

    finally:
        sock.close()
        total = sent + dropped
        pct   = dropped / total * 100 if total else 0
        print(f"  [TX] stopped · sent={sent:,} dropped={dropped:,} ({pct:.1f}%)")


# ═════════════════════════════════════════════════════════════════════════════
#  RECEIVER THREAD
# ═════════════════════════════════════════════════════════════════════════════

def receiver_worker(cfg: Config, buf: RingBuffer, stop: threading.Event) -> None:
    """
    Listens on UDP, validates the 2-byte magic sentinel, unpacks the struct,
    and pushes samples into the shared RingBuffer.

    The magic sentinel guards against:
      - Stale packets from a previous run
      - Any random UDP traffic on the port
      - Partial/corrupt frames (wrong length)
    """
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 1 << 20)   # 1 MB kernel buffer
    sock.settimeout(0.3)
    sock.bind(("", cfg.port))
    print(f"  [RX] bound to :{cfg.port} · expecting {PACKET_BYTES}-byte frames")

    try:
        while not stop.is_set():
            try:
                data, _ = sock.recvfrom(64)
            except socket.timeout:
                continue

            # Frame validation
            if len(data) != PACKET_BYTES or data[:2] != MAGIC:
                continue

            try:
                seq, t, value = struct.unpack(STRUCT_FMT, data[2:])
            except struct.error:
                continue

            buf.push(seq, t, value)

    finally:
        sock.close()
        print(f"  [RX] closed · rx={buf.rx:,} gaps={buf.gaps:,}")


# ═════════════════════════════════════════════════════════════════════════════
#  OSCILLOSCOPE  —  dark-pink / magenta glow aesthetic
# ═════════════════════════════════════════════════════════════════════════════

# Palette
C_BG      = "#0d0710"      # near-black with warm purple tint
C_PANEL   = "#110915"
C_GRID    = "#2a0f24"
C_TRACE   = "#ff2d9f"      # hot pink
C_GLOW    = "#ff2d9f"
C_DIM     = "#5a0f3f"
C_ACCENT  = "#ff79c6"      # lavender-pink accent
C_TEXT    = "#ffb3e0"      # soft pink text
C_WARN    = "#ff5555"
C_GOOD    = "#50fa7b"
C_MID     = "#f1fa8c"


def _make_figure(cfg: Config) -> tuple:
    fig = plt.figure(figsize=(14, 7.5), facecolor=C_BG)
    fig.canvas.manager.set_window_title("UDP OSCILLOSCOPE  ·  Day 21")

    gs = gridspec.GridSpec(
        3, 3,
        figure=fig,
        height_ratios=[0.55, 7, 1.3],
        width_ratios=[3, 3, 2],
        hspace=0.12,
        wspace=0.28,
        left=0.055, right=0.97,
        top=0.93,   bottom=0.07,
    )

    # ── Header row ──────────────────────────────────────────────────────────
    ax_title = fig.add_subplot(gs[0, :])
    ax_title.set_facecolor(C_BG)
    ax_title.axis("off")
    ax_title.text(
        0.0, 0.5,
        "UDP OSCILLOSCOPE",
        color=C_TRACE, fontsize=18, fontweight="bold",
        fontfamily="monospace", va="center", transform=ax_title.transAxes,
    )
    ax_title.text(
        0.0, -0.35,
        f"port {cfg.port}  ·  {cfg.rate} pkt/s  ·  {cfg.freq} Hz sine  ·  "
        f"loss target {cfg.loss:.0f}%  ·  window {cfg.window:.1f}s",
        color=C_ACCENT, fontsize=8.5, fontfamily="monospace",
        va="center", transform=ax_title.transAxes,
    )
    ax_title.text(
        1.0, 0.5,
        "DAY 21",
        color=C_DIM, fontsize=22, fontweight="bold",
        fontfamily="monospace", va="center", ha="right",
        transform=ax_title.transAxes,
    )

    # ── Main waveform (spans 2 columns) ────────────────────────────────────
    ax_wave = fig.add_subplot(gs[1, :2])
    ax_wave.set_facecolor(C_PANEL)
    ax_wave.set_xlim(0, cfg.window)
    ax_wave.set_ylim(-1.7, 1.7)
    ax_wave.set_ylabel("Amplitude (V)", color=C_TEXT, fontsize=9, fontfamily="monospace")
    ax_wave.set_xlabel("Time  (s)", color=C_TEXT, fontsize=9, fontfamily="monospace")
    ax_wave.tick_params(colors=C_DIM, labelsize=7.5)
    for sp in ax_wave.spines.values():
        sp.set_edgecolor(C_GRID)
    ax_wave.grid(True, color=C_GRID, linewidth=0.6, linestyle="--", alpha=0.8)
    ax_wave.axhline(0,    color=C_DIM, linewidth=0.5, linestyle=":")
    ax_wave.axhline( 1.0, color=C_DIM, linewidth=0.3, linestyle=":", alpha=0.5)
    ax_wave.axhline(-1.0, color=C_DIM, linewidth=0.3, linestyle=":", alpha=0.5)

    # Glow layers (widest first, most transparent)
    glow3, = ax_wave.plot([], [], color=C_GLOW, linewidth=10, alpha=0.04, solid_capstyle="round")
    glow2, = ax_wave.plot([], [], color=C_GLOW, linewidth=5,  alpha=0.09, solid_capstyle="round")
    glow1, = ax_wave.plot([], [], color=C_GLOW, linewidth=2.5,alpha=0.25, solid_capstyle="round")
    line,  = ax_wave.plot([], [], color=C_TRACE, linewidth=1.2, alpha=0.95, solid_capstyle="round")

    # ── Stats panel (right column) ──────────────────────────────────────────
    ax_stat = fig.add_subplot(gs[1, 2])
    ax_stat.set_facecolor(C_PANEL)
    ax_stat.axis("off")
    for sp in ax_stat.spines.values():
        sp.set_edgecolor(C_GRID)

    # Loss meter background bar
    bar_bg = mpatches.FancyBboxPatch(
        (0.05, 0.10), 0.90, 0.12,
        boxstyle="round,pad=0.01",
        linewidth=0.8, edgecolor=C_GRID,
        facecolor=C_BG, transform=ax_stat.transAxes, zorder=2,
    )
    bar_fill = mpatches.FancyBboxPatch(
        (0.05, 0.10), 0.0, 0.12,
        boxstyle="round,pad=0.01",
        linewidth=0, edgecolor="none",
        facecolor=C_GOOD, transform=ax_stat.transAxes, zorder=3,
    )
    ax_stat.add_patch(bar_bg)
    ax_stat.add_patch(bar_fill)

    stat_kv = {}   # label → text artist

    def _kv(key: str, y: float, color: str = C_TEXT) -> None:
        ax_stat.text(0.05, y + 0.045, key, color=C_DIM, fontsize=7.5,
                     fontfamily="monospace", transform=ax_stat.transAxes)
        stat_kv[key] = ax_stat.text(
            0.05, y, "─", color=color, fontsize=11, fontweight="bold",
            fontfamily="monospace", transform=ax_stat.transAxes,
        )

    ax_stat.text(0.05, 0.97, "SIGNAL STATS", color=C_ACCENT, fontsize=9,
                 fontfamily="monospace", fontweight="bold", va="top",
                 transform=ax_stat.transAxes)

    _kv("LOSS %",   0.82, C_WARN)
    _kv("RX PKTS",  0.68, C_TEXT)
    _kv("GAPS",     0.54, C_TEXT)
    _kv("SAMPLES",  0.40, C_TEXT)
    _kv("Vpp",      0.26, C_ACCENT)

    loss_label = ax_stat.text(0.05, 0.23, "LOSS METER", color=C_DIM,
                              fontsize=7, fontfamily="monospace",
                              transform=ax_stat.transAxes)

    # ── Bottom status strip ─────────────────────────────────────────────────
    ax_bot = fig.add_subplot(gs[2, :])
    ax_bot.set_facecolor("#09040d")
    ax_bot.axis("off")
    status_txt = ax_bot.text(
        0.01, 0.6, "● BINDING...",
        color=C_ACCENT, fontsize=8.5, fontfamily="monospace",
        va="center", transform=ax_bot.transAxes,
    )
    fps_txt = ax_bot.text(
        0.87, 0.6, "",
        color=C_DIM, fontsize=8, fontfamily="monospace",
        va="center", transform=ax_bot.transAxes,
    )

    return (fig, ax_wave, line, glow1, glow2, glow3,
            stat_kv, bar_fill, status_txt, fps_txt)


def run_oscilloscope(cfg: Config, buf: RingBuffer, stop: threading.Event) -> None:
    (fig, ax_wave, line, glow1, glow2, glow3,
     stat_kv, bar_fill, status_txt, fps_txt) = _make_figure(cfg)

    _frame_times: list[float] = []
    _last_rx = [0]

    def update(_frame: int):
        ts, vs = buf.snapshot(cfg.window)

        # ── No data yet ──────────────────────────────────────────────────
        if ts.size < 2:
            for g in (line, glow1, glow2, glow3):
                g.set_data([], [])
            status_txt.set_text("● WAITING FOR SENDER …")
            status_txt.set_color(C_MID)
            return line, glow1, glow2, glow3, status_txt

        # ── Waveform ─────────────────────────────────────────────────────
        for g in (line, glow1, glow2, glow3):
            g.set_data(ts, vs)
        ax_wave.set_xlim(0, max(ts[-1], cfg.window))

        # ── Loss colour ───────────────────────────────────────────────────
        loss = buf.loss_pct
        if loss < 2:
            lc, bar_c, status = C_GOOD, C_GOOD,  "● SIGNAL CLEAN"
        elif loss < 15:
            lc, bar_c, status = C_MID,  C_MID,   "▲ LIGHT LOSS"
        else:
            lc, bar_c, status = C_WARN, C_WARN,  "■ HEAVY LOSS — waveform degraded"

        stat_kv["LOSS %"].set_text(f"{loss:.1f}%")
        stat_kv["LOSS %"].set_color(lc)
        stat_kv["RX PKTS"].set_text(f"{buf.rx:,}")
        stat_kv["GAPS"].set_text(f"{buf.gaps:,}")
        stat_kv["SAMPLES"].set_text(f"{len(vs):,}")
        vpp = float(vs.max() - vs.min())
        stat_kv["Vpp"].set_text(f"{vpp:.3f} V")

        # Loss bar fill width  (0.90 wide total, x starts at 0.05)
        fill_w = min(loss / 100, 1.0) * 0.90
        bar_fill.set_width(fill_w)
        bar_fill.set_facecolor(bar_c)

        status_txt.set_text(status)
        status_txt.set_color(lc)

        # ── FPS counter ───────────────────────────────────────────────────
        now = time.perf_counter()
        _frame_times.append(now)
        cutoff = now - 1.0
        while _frame_times and _frame_times[0] < cutoff:
            _frame_times.pop(0)
        fps_txt.set_text(f"~{len(_frame_times)} fps  ·  {buf.rx - _last_rx[0]} pkt/s")
        _last_rx[0] = buf.rx

        return line, glow1, glow2, glow3, stat_kv["LOSS %"], \
               stat_kv["RX PKTS"], stat_kv["GAPS"], stat_kv["SAMPLES"], \
               stat_kv["Vpp"], bar_fill, status_txt, fps_txt

    ani = animation.FuncAnimation(
        fig, update,
        interval=30,
        blit=True,
        cache_frame_data=False,
    )

    def on_close(_):
        stop.set()

    fig.canvas.mpl_connect("close_event", on_close)

    try:
        plt.show()
    finally:
        stop.set()


# ═════════════════════════════════════════════════════════════════════════════
#  ENTRY POINT
# ═════════════════════════════════════════════════════════════════════════════

def parse_args() -> Config:
    p = argparse.ArgumentParser(
        description="UDP Oscilloscope — portfolio-grade real-time sensor streamer",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=(
            "Examples:\n"
            "  python oscilloscope.py\n"
            "  python oscilloscope.py --loss 30\n"
            "  python oscilloscope.py --loss 60 --freq 5 --rate 1000 --window 3\n"
        ),
    )
    p.add_argument("--port",   type=int,   default=5005,  help="UDP port (default 5005)")
    p.add_argument("--rate",   type=int,   default=500,   help="Packets/sec (default 500)")
    p.add_argument("--freq",   type=float, default=2.0,   help="Sine frequency Hz (default 2.0)")
    p.add_argument("--loss",   type=float, default=0.0,   help="Simulated loss %% (default 0)")
    p.add_argument("--window", type=float, default=2.0,   help="Display window seconds (default 2.0)")
    ns = p.parse_args()
    if not 0 <= ns.loss <= 100:
        p.error("--loss must be 0-100")
    return Config(port=ns.port, rate=ns.rate, freq=ns.freq,
                  loss=ns.loss, window=ns.window)


def main() -> None:
    cfg  = parse_args()
    buf  = RingBuffer(maxlen=60_000)
    stop = threading.Event()

    banner = f"""
╔══════════════════════════════════════════════════════════╗
║  UDP OSCILLOSCOPE  ·  Day 21                            ║
║  port={cfg.port}  rate={cfg.rate}Hz  freq={cfg.freq}Hz  loss={cfg.loss:.0f}%  ║
╚══════════════════════════════════════════════════════════╝"""
    print(banner)

    # Both threads are daemon=True  →  they die automatically when main() exits
    rx = threading.Thread(target=receiver_worker, args=(cfg, buf, stop),
                          name="RX", daemon=True)
    tx = threading.Thread(target=sender_worker,   args=(cfg, stop),
                          name="TX", daemon=True)

    rx.start()  # bind socket first
    tx.start()  # then sender starts 0.4s later (see sender_worker)

    run_oscilloscope(cfg, buf, stop)   # blocks until window is closed

    stop.set()
    tx.join(timeout=2)
    rx.join(timeout=2)

    print(f"\n  Final · rx={buf.rx:,}  gaps={buf.gaps:,}  loss={buf.loss_pct:.2f}%")


if __name__ == "__main__":
    main()
