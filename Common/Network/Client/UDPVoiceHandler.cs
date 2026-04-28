using System;
using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using System.Runtime.CompilerServices;
using System.Text;
using System.Threading;
using Ciribob.DCS.SimpleRadio.Standalone.Common.Models;
using Ciribob.DCS.SimpleRadio.Standalone.Common.Models.EventMessages;
using Ciribob.DCS.SimpleRadio.Standalone.Common.Network.Singletons;
using NLog;

namespace Ciribob.DCS.SimpleRadio.Standalone.Common.Network.Client;

public class UDPVoiceHandler
{
    private static readonly TimeSpan UDP_VOIP_TIMEOUT = TimeSpan.FromSeconds(42);
    private static readonly TimeSpan PING_INTERVAL = TimeSpan.FromSeconds(15);
    private static readonly int RECEIVE_POLL_MS = 500;
    private static readonly Logger Logger = LogManager.GetCurrentClassLogger();

    // Outgoing packets: BlockingCollection lets the send thread sleep instead of spinning.
    private readonly BlockingCollection<byte[]> _outgoing = new();
    private readonly byte[] _guidAsciiBytes;
    private CancellationTokenSource _stopRequest;
    private readonly IPEndPoint _serverEndpoint;
    private volatile bool _ready;
    private volatile bool _started;

    // Shared between receive and send threads; volatile ensures visibility on recreation.
    private volatile UdpClient _listener;

    public UDPVoiceHandler(string guid, IPEndPoint endPoint)
    {
        _guidAsciiBytes = Encoding.ASCII.GetBytes(guid);
        _serverEndpoint = endPoint;
    }

    public BlockingCollection<byte[]> EncodedAudio { get; } = new();

    public bool Ready
    {
        get => _ready;
        private set
        {
            if (_ready != value)
            {
                _ready = value;
                EventBus.Instance.PublishOnUIThreadAsync(new VOIPStatusMessage(_ready));
            }
        }
    }

    [MethodImpl(MethodImplOptions.Synchronized)]
    public void Connect()
    {
        if (!_started)
        {
            _started = true;
            _stopRequest = new CancellationTokenSource();
            _listener = SetupListener();

            StartThread(ReceiveLoop, "SRS-UDP-Receive");
            StartThread(SendLoop, "SRS-UDP-Send");
        }
    }

    private static void StartThread(ThreadStart method, string name)
    {
        new Thread(method)
        {
            IsBackground = true,
            Name = name,
            Priority = ThreadPriority.AboveNormal
        }.Start();
    }

    private UdpClient SetupListener()
    {
        Ready = false;
        var listener = new UdpClient();
        listener.Connect(_serverEndpoint);

        if (OperatingSystem.IsWindows())
        {
            try
            {
                listener.AllowNatTraversal(true);
            }
            catch (Exception ex)
            {
                Logger.Warn(ex, "Unable to set NAT traversal for UDP voice socket");
            }
        }

        return listener;
    }

    private void CloseListener(UdpClient listener)
    {
        Ready = false;
        try
        {
            listener.Close();
        }
        catch (Exception e)
        {
            Logger.Warn(e, "Failed to close listener");
        }
    }

    // Dedicated receive thread — never touches the thread pool.
    private void ReceiveLoop()
    {
        Logger.Info("UDP Receive Loop - Starting");
        var lastHeartbeat = DateTime.UtcNow;
        var lastPing = DateTime.MinValue;

        try
        {
            _listener.Client.ReceiveTimeout = RECEIVE_POLL_MS;

            while (!_stopRequest.IsCancellationRequested)
            {
                if ((DateTime.UtcNow - lastPing) >= PING_INTERVAL)
                {
                    SendPing();
                    lastPing = DateTime.UtcNow;
                }

                try
                {
                    var remoteEP = _serverEndpoint;
                    var bytes = _listener.Receive(ref remoteEP);
                    lastHeartbeat = DateTime.UtcNow;

                    if (bytes?.Length == 22)
                    {
                        if (!Ready)
                            Logger.Info("Received initial Ping Back from Server");
                        Ready = true;
                    }
                    else if (Ready && bytes?.Length > 22)
                    {
                        EncodedAudio.Add(bytes);
                    }
                }
                catch (SocketException ex) when (ex.SocketErrorCode == SocketError.TimedOut)
                {
                    // No packet within the poll window — normal, loop continues.
                }

                if ((DateTime.UtcNow - lastHeartbeat) >= UDP_VOIP_TIMEOUT)
                {
                    Logger.Error("VoIP Timeout - Recreating VoIP Connection");
                    RecreateListener();
                    lastHeartbeat = DateTime.UtcNow;
                    lastPing = DateTime.MinValue;
                }
            }
        }
        catch (Exception ex) when (!_stopRequest.IsCancellationRequested)
        {
            Logger.Error(ex, "Fatal error in UDP receive loop");
        }
        finally
        {
            CloseListener(_listener);
            _started = false;
            Logger.Info("UDP Receive Loop - Stopped");
        }
    }

    // Dedicated send thread — blocks on the queue, never touches the thread pool.
    private void SendLoop()
    {
        Logger.Info("UDP Send Loop - Starting");
        try
        {
            foreach (var packet in _outgoing.GetConsumingEnumerable(_stopRequest.Token))
            {
                try
                {
                    _listener.Send(packet);
                }
                catch (Exception ex) when (!_stopRequest.IsCancellationRequested)
                {
                    Logger.Error(ex, "Exception sending UDP packet");
                }
            }
        }
        catch (OperationCanceledException) { }
        catch (Exception ex)
        {
            Logger.Error(ex, "Fatal error in UDP send loop");
        }

        Logger.Info("UDP Send Loop - Stopped");
    }

    private void SendPing()
    {
        try
        {
            _listener.Send(_guidAsciiBytes);
        }
        catch (Exception ex) when (!_stopRequest.IsCancellationRequested)
        {
            Logger.Warn(ex, "Exception sending ping");
        }
    }

    // Closes old socket (which unblocks any in-flight Receive) then opens a fresh one.
    private void RecreateListener()
    {
        var old = _listener;
        _listener = SetupListener();
        _listener.Client.ReceiveTimeout = RECEIVE_POLL_MS;
        CloseListener(old);
    }

    public void RequestStop()
    {
        try
        {
            _stopRequest?.Cancel();
        }
        catch (Exception) { }

        // Unblock the send thread's GetConsumingEnumerable.
        try
        {
            _outgoing.CompleteAdding();
        }
        catch (Exception) { }
    }

    public bool Send(UDPVoicePacket udpVoicePacket, bool gatewayClient = false)
    {
        if (udpVoicePacket != null)
            try
            {
                if (!gatewayClient)
                {
                    udpVoicePacket.GuidBytes ??= _guidAsciiBytes;
                    udpVoicePacket.OriginalClientGuidBytes ??= _guidAsciiBytes;
                }

                _outgoing.Add(udpVoicePacket.EncodePacket());
                return true;
            }
            catch (Exception e)
            {
                Logger.Error(e, "Exception Sending Audio Message");
            }

        return false;
    }
}
