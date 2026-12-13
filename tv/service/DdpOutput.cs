using System;
using System.Net;
using System.Net.Sockets;
using System.Threading;
using static System.FormattableString;

namespace Service
{
    // Direct DDP output to an OpenBeken DDP receiver. The frame contains edge samples,
    // not an image: interpolate them into the physical strip order.
    //
    // Physical order (viewed facing the TV): right bottom->top (7), top right->left (14),
    // left top->bottom (7). No bottom LEDs. RGB24 DDP packets use a 10-byte header.
    sealed class DdpOutput : IDisposable
    {
        private const int HeaderSize = 10;
        private const byte DdpVersion1 = 0x40;
        private const byte DdpTypeRgb24 = 0x0B;

        private readonly UdpClient _udp = new UdpClient();
        private readonly IPEndPoint _target;
        private readonly int _rightCount;
        private readonly int _topCount;
        private readonly int _leftCount;
        private readonly byte[] _packet;
        private readonly Action<string, string> _log;
        private readonly AutoResetEvent _wake = new AutoResetEvent(false);
        private readonly Thread _worker;
        private EdgeFrame _latestFrame;
        private int _stopping;
        private long _framesSent;
        private int _failures;
        private volatile string _lastError;

        public DdpOutput(string host, int port, int ledCount, Action<string, string> log)
        {
            if (string.IsNullOrWhiteSpace(host)) throw new ArgumentException("DDP host is required", nameof(host));
            if (port < 1 || port > 65535) throw new ArgumentOutOfRangeException(nameof(port));
            if (ledCount != 28) throw new ArgumentOutOfRangeException(nameof(ledCount), "This layout is 7 right + 14 top + 7 left");
            _target = new IPEndPoint(IPAddress.Parse(host), port);
            _rightCount = 7;
            _topCount = 14;
            _leftCount = 7;
            _packet = new byte[HeaderSize + ledCount * 3];
            _log = log;
            _packet[0] = DdpVersion1;
            _packet[2] = DdpTypeRgb24;
            _packet[8] = (byte)((ledCount * 3) >> 8);
            _packet[9] = (byte)(ledCount * 3);
            _worker = new Thread(WorkerLoop) { IsBackground = true, Name = "OpenBeken DDP sender" };
            _worker.Start();
        }

        // Capture thread only replaces the pending frame; network I/O runs on the sender thread.
        // If capture is faster than the network, the newest frame wins instead of building a queue.
        public void Send(EdgeFrame frame)
        {
            if (Volatile.Read(ref _stopping) != 0) return;
            Interlocked.Exchange(ref _latestFrame, frame);
            _wake.Set();
        }

        private void WorkerLoop()
        {
            while (true)
            {
                _wake.WaitOne();
                if (Volatile.Read(ref _stopping) != 0) return;
                var frame = Interlocked.Exchange(ref _latestFrame, null);
                if (frame == null) continue;
                SendFrame(frame);
            }
        }

        private void SendFrame(EdgeFrame frame)
        {
            try
            {
                int o = HeaderSize;
                // Right side: physical bottom->top, reverse EdgeFrame right top->bottom.
                for (int i = 0; i < _rightCount; i++)
                    Sample(frame.Rgb, frame.RightOffset, frame.V, 1.0 - Position(i, _rightCount), _packet, ref o);
                // Top: physical right->left, reverse EdgeFrame top left->right.
                for (int i = 0; i < _topCount; i++)
                    Sample(frame.Rgb, frame.TopOffset, frame.H, 1.0 - Position(i, _topCount), _packet, ref o);
                // Left side: physical top->bottom, reverse EdgeFrame left bottom->top.
                for (int i = 0; i < _leftCount; i++)
                    Sample(frame.Rgb, frame.LeftOffset, frame.V, 1.0 - Position(i, _leftCount), _packet, ref o);

                // OpenBeken's DDP receiver ignores sequence and destination fields; leave them zero,
                // matching its own DDP sender's header construction.
                _udp.Send(_packet, _packet.Length, _target);
                Interlocked.Increment(ref _framesSent);
            }
            catch (ObjectDisposedException) { }
            catch (Exception ex)
            {
                _lastError = ex.Message;
                int failures = Interlocked.Increment(ref _failures);
                if (failures == 1 || failures % 100 == 0)
                    _log?.Invoke("DdpSendError", Invariant($"target={_target} failures={failures} err={ex.Message}"));
            }
        }

        private static double Position(int index, int count) => count <= 1 ? 0.5 : (double)index / (count - 1);

        private static void Sample(byte[] rgb, int offset, int count, double position, byte[] packet, ref int dst)
        {
            double t = position * (count - 1);
            int lo = Math.Min((int)t, count - 1);
            int hi = Math.Min(lo + 1, count - 1);
            double f = t - lo;
            int a = offset + lo * 3;
            int b = offset + hi * 3;
            for (int c = 0; c < 3; c++)
                packet[dst++] = (byte)Math.Round(rgb[a + c] + (rgb[b + c] - rgb[a + c]) * f);
        }

        public void WriteStatus(System.Text.Json.Utf8JsonWriter w)
        {
            w.WriteStartObject();
            w.WriteBoolean("enabled", true);
            w.WriteString("endpoint", _target.ToString());
            w.WriteNumber("leds", _rightCount + _topCount + _leftCount);
            w.WriteNumber("framesSent", Interlocked.Read(ref _framesSent));
            w.WriteNumber("sendErrors", Volatile.Read(ref _failures));
            w.WriteString("lastError", _lastError);
            w.WriteEndObject();
        }

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _stopping, 1) != 0) return;
            _wake.Set();
            _worker.Join(1000);
            _udp.Dispose();
            _wake.Dispose();
        }
    }
}
