<div align="center">

<img src="https://readme-typing-svg.demolab.com?font=JetBrains+Mono&weight=700&size=13&duration=3000&pause=1000&color=FF2D9F&center=true&vCenter=true&width=600&lines=receiving+packets...;rendering+waveform...;loss+detected...;signal+degrading..." alt="typing" />

# 🌸 UDP OSCILLOSCOPE

### *Neon Signal Lab — Day 21 · BUILDCORED ORCAS*

**Watch a sine wave bleed across a wire. Then watch it fall apart.**

<br/>

![Python](https://img.shields.io/badge/PYTHON-3.9+-ff2d9f?style=flat-square&logo=python&logoColor=white&labelColor=1a001a)
![Matplotlib](https://img.shields.io/badge/MATPLOTLIB-3.x-ff79c6?style=flat-square&logo=python&logoColor=white&labelColor=1a001a)
![UDP](https://img.shields.io/badge/PROTOCOL-UDP-b967ff?style=flat-square&logoColor=white&labelColor=1a001a)
![Threads](https://img.shields.io/badge/THREADING-YES-ff2d9f?style=flat-square&labelColor=1a001a)
![Loss](https://img.shields.io/badge/PACKET_LOSS-SIMULATED-ff79c6?style=flat-square&labelColor=1a001a)
![Status](https://img.shields.io/badge/STATUS-SHIPPED-ff2d9f?style=flat-square&labelColor=1a001a)
![Hardware](https://img.shields.io/badge/HARDWARE_INSPIRED-YES-b967ff?style=flat-square&labelColor=1a001a)

<br/>

> *Your sensors are already blasting data over wires.*
> *UDP Oscilloscope makes that visible — and lets you watch it break.*

A portfolio-grade Python system that simulates real embedded sensor streaming
over **localhost UDP**, renders it as a **live glowing oscilloscope**,
and lets you dial in **controlled packet loss** to watch the waveform degrade in real time.

</div>

---

## ⚡ 30-second launch

```bash
pip install matplotlib numpy
python oscilloscope.py
```

A dark pink oscilloscope window opens. Sine wave appears immediately.

---

## 🧪 the experiments (do these in order)

```bash
# 1. clean signal — smooth 2Hz sine wave, loss = 0%
python oscilloscope.py

# 2. light damage — waveform starts cracking at the edges
python oscilloscope.py --loss 20

# 3. medium chaos — visible gaps, loss meter turns yellow
python oscilloscope.py --loss 50

# 4. full breakdown — waveform barely recognisable, meter goes red
python oscilloscope.py --loss 80

# 5. crank the frequency — 5Hz sine, wider window
python oscilloscope.py --freq 5 --window 3

# 6. feel the throughput — 1000 packets per second
python oscilloscope.py --rate 1000
```

> 💡 Watch the **LOSS %** stat and the **meter bar** in the top-right panel.
> That number is computed purely from sequence number gaps — no sender coordination needed.

---

## 🏗️ architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                      ONE PYTHON PROCESS                         │
│                                                                 │
│  ┌─ Thread TX ──────────────────────────────────────────────┐   │
│  │  math.sin(t) + gaussian noise                            │   │
│  │  struct.pack("!IdF", seq, timestamp, value)              │   │
│  │  prepend 0xFACE magic sentinel  →  socket.sendto()       │   │
│  └──────────────────────── UDP :5005 ───────────────────────┘   │
│                                ▼                                │
│  ┌─ Thread RX ──────────────────────────────────────────────┐   │
│  │  socket.recvfrom()  →  validate magic  →  struct.unpack  │   │
│  │  detect seq gaps  →  count drops  →  RingBuffer.push()   │   │
│  └──────────────────────── feeds ───────────────────────────┘   │
│                                ▼                                │
│  ┌─ Main Thread ────────────────────────────────────────────┐   │
│  │  FuncAnimation 30fps  →  RingBuffer.snapshot()           │   │
│  │  3-layer pink glow trace  +  live stats panel            │   │
│  └──────────────────────────────────────────────────────────┘   │
└─────────────────────────────────────────────────────────────────┘
```

> Even though everything lives in one file, the sender and receiver communicate
> over **real kernel-routed UDP**. Same network stack as two machines on a LAN.

---

## 📦 the packet (18 bytes on the wire)

```
 0    1  │  2  3  4  5  │  6  7  8  9  10  11  12  13  │  14  15  16  17
─────────┼──────────────┼────────────────────────────────┼────────────────
0xFA 0xCE│   seq_num    │         timestamp              │     value
  magic  │   uint32 BE  │         float64 BE             │    float32 BE
 2 bytes │    4 bytes   │          8 bytes               │     4 bytes
─────────┼──────────────┼────────────────────────────────┼────────────────
framing  │ loss detect  │   timing / jitter measure      │  sensor data
```

`struct format: "!IdF"` — big-endian, unsigned int + double + float

**Why magic bytes?** Any packet not starting with `0xFACE` is silently dropped.
Protects against stale packets, corrupt frames, leftover OS buffers.
UART does the same with `0xAA 0x55`. USB has sync bytes. CAN has a SOF bit.

**Why sequence numbers?** If the receiver sees `seq=99` then `seq=102`,
it knows packets 100 and 101 were dropped — with zero input from the sender.
Pure receiver-side loss detection.

---

## 🎓 what you're actually learning

| this code | the real embedded world |
|-----------|------------------------|
| `struct.pack("!IdF")` | `memcpy(&buf, &frame, sizeof(frame))` in C |
| magic bytes `0xFACE` | UART SOF sentinel `0xAA 0x55` |
| sequence number gaps | missing CAN frames / dropped UART bytes |
| `SO_RCVBUF = 1MB` | sizing a DMA ring buffer in firmware |
| `time.sleep` jitter | timer drift on non-RTOS bare-metal |
| `--loss 60` | bad cable / RF interference / bus collision |
| `RingBuffer` class | circular DMA buffer read by ISR |

Every embedded sensor that streams data — over UART, CAN, SPI, Ethernet —
faces the same challenges: **framing, loss, ordering, jitter**.
This is all of them, in 300 lines.

---

## ⚙️ options

| flag | default | description |
|------|---------|-------------|
| `--port` | `5005` | UDP port |
| `--rate` | `500` | packets per second |
| `--freq` | `2.0` | sine wave frequency (Hz) |
| `--loss` | `0` | simulated packet loss % (0–100) |
| `--window` | `2.0` | seconds of waveform history shown |

---

## 🔧 troubleshooting

**nothing appears on screen**
→ wait 2s — receiver binds socket before sender starts
→ port conflict check: `lsof -i UDP:5005`

**`TkAgg` error**
→ edit line 14: `matplotlib.use("Qt5Agg")` + `pip install PyQt5`
→ macOS: `matplotlib.use("MacOSX")`

**waveform is flat / just noise**
→ port conflict — something else is on :5005
→ check `PACKET_FORMAT` in code matches on both sides (it will — it's one file)

**high cpu**
→ `python oscilloscope.py --rate 100`

---

## 🚀 where to take this next

- **FFT panel** — add `np.fft.rfft(vs)` as a second subplot. watch harmonics appear.
- **second channel** — transmit two sine waves at different freqs, render both traces
- **real hardware** — swap `socket.sendto` for `serial.write()` via PySerial. framing is identical.
- **jitter plot** — `np.diff(ts)` as a third panel. timing irregularities become visible.
- **packet reordering** — buffer out-of-order frames and sort by seq before rendering

---

<div align="center">

```
oscilloscope.py   ←  sender + receiver + oscilloscope, one file
README.md         ←  you are here 🌸
```

*built for BUILDCORED ORCAS · Day 21 · UDP streaming + packet loss + live oscilloscope*

</div>
