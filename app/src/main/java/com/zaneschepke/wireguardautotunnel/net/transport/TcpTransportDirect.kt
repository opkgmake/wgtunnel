package com.zaneschepke.wireguardautotunnel.net.transport

import java.io.BufferedInputStream
import java.io.BufferedOutputStream
import java.io.DataInputStream
import java.io.DataOutputStream
import java.io.IOException
import java.net.DatagramPacket
import java.net.DatagramSocket
import java.net.InetSocketAddress
import java.net.Socket
import java.net.SocketAddress
import java.net.SocketException
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicReference
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.supervisorScope
import timber.log.Timber

class TcpTransportDirect(
    private val serverHost: String,
    private val serverPort: Int,
) : Transport {

    private val scope = CoroutineScope(Dispatchers.IO + SupervisorJob())
    private val localSocket: DatagramSocket =
        DatagramSocket(null).apply {
            reuseAddress = false
            bind(InetSocketAddress("127.0.0.1", 0))
        }
    private val clientAddress = AtomicReference<SocketAddress?>()
    private val started = AtomicBoolean(false)
    private val closed = AtomicBoolean(false)

    private var tcpSocket: Socket? = null
    private var inputStream: DataInputStream? = null
    private var outputStream: DataOutputStream? = null
    private var udpToTcpJob: Job? = null
    private var tcpToUdpJob: Job? = null

    override fun localUdpAddr(): InetSocketAddress {
        return InetSocketAddress("127.0.0.1", localSocket.localPort)
    }

    override fun start(): Boolean {
        if (!started.compareAndSet(false, true)) {
            return true
        }

        return try {
            val socket = Socket()
            socket.tcpNoDelay = true
            socket.connect(InetSocketAddress(serverHost, serverPort))
            tcpSocket = socket
            inputStream = DataInputStream(BufferedInputStream(socket.getInputStream()))
            outputStream = DataOutputStream(BufferedOutputStream(socket.getOutputStream()))
            startForwarding()
            true
        } catch (e: IOException) {
            Timber.e(e, "Failed to start TCP transport to %s:%d", serverHost, serverPort)
            started.set(false)
            close()
            false
        }
    }

    private fun startForwarding() {
        val out = outputStream ?: return
        val input = inputStream ?: return

        udpToTcpJob =
            scope.launch {
                val buffer = ByteArray(65_535)
                while (isActive) {
                    val packet = DatagramPacket(buffer, buffer.size)
                    try {
                        localSocket.receive(packet)
                    } catch (e: SocketException) {
                        if (isActive) {
                            Timber.w(e, "UDP receive failed for TCP transport")
                        }
                        break
                    }

                    clientAddress.set(packet.socketAddress)
                    val payload = packet.copyData()
                    try {
                        TcpFraming.writePacket(out, payload)
                    } catch (e: IOException) {
                        if (isActive) {
                            Timber.w(e, "Failed writing framed packet to TCP")
                        }
                        break
                    }
                }
                triggerClose()
            }

        tcpToUdpJob =
            scope.launch {
                supervisorScope {
                    while (isActive) {
                        val payload = try {
                            TcpFraming.readPacket(input)
                        } catch (e: IOException) {
                            if (isActive) {
                                Timber.w(e, "Failed reading framed packet from TCP")
                            }
                            null
                        } ?: break

                        val target = clientAddress.get()
                        if (target != null) {
                            val packet = DatagramPacket(payload, payload.size)
                            packet.socketAddress = target
                            try {
                                localSocket.send(packet)
                            } catch (e: IOException) {
                                if (isActive) {
                                    Timber.w(e, "Failed sending packet to local WireGuard socket")
                                }
                                break
                            }
                        }
                    }
                }
                triggerClose()
            }
    }

    private fun DatagramPacket.copyData(): ByteArray {
        val payload = ByteArray(length)
        System.arraycopy(data, offset, payload, 0, length)
        return payload
    }

    private fun triggerClose() {
        close()
    }

    override fun close() {
        if (closed.compareAndSet(false, true)) {
            closeInternal()
        }
    }

    private fun closeInternal() {
        try {
            udpToTcpJob?.cancel()
            tcpToUdpJob?.cancel()
        } finally {
            runCatching { inputStream?.close() }
            runCatching { outputStream?.close() }
            runCatching { tcpSocket?.close() }
            if (!localSocket.isClosed) {
                runCatching { localSocket.close() }
            }
            scope.cancel()
            started.set(false)
        }
    }
}
