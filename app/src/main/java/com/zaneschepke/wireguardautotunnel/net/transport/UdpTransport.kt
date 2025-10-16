package com.zaneschepke.wireguardautotunnel.net.transport

import java.io.IOException
import java.net.DatagramPacket
import java.net.DatagramSocket
import java.net.InetSocketAddress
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
import timber.log.Timber

class UdpTransport(
    private val remote: InetSocketAddress,
) : Transport {

    private val scope = CoroutineScope(Dispatchers.IO + SupervisorJob())
    private val localSocket: DatagramSocket =
        DatagramSocket(null).apply {
            reuseAddress = false
            bind(InetSocketAddress("127.0.0.1", 0))
        }
    private val remoteSocket = DatagramSocket()
    private val clientAddress = AtomicReference<SocketAddress?>()
    private val started = AtomicBoolean(false)
    private val closed = AtomicBoolean(false)

    private var udpToRemoteJob: Job? = null
    private var remoteToUdpJob: Job? = null

    override fun localUdpAddr(): InetSocketAddress {
        return InetSocketAddress("127.0.0.1", localSocket.localPort)
    }

    override fun start(): Boolean {
        if (!started.compareAndSet(false, true)) {
            return true
        }

        return try {
            if (!remoteSocket.isConnected) {
                remoteSocket.connect(remote)
            }
            startForwarding()
            true
        } catch (e: SocketException) {
            Timber.e(e, "Failed to start UDP transport to %s", remote)
            started.set(false)
            close()
            false
        }
    }

    private fun startForwarding() {
        udpToRemoteJob =
            scope.launch {
                val buffer = ByteArray(65_535)
                while (isActive) {
                    val packet = DatagramPacket(buffer, buffer.size)
                    try {
                        localSocket.receive(packet)
                    } catch (e: SocketException) {
                        if (isActive) {
                            Timber.w(e, "Failed to receive packet from local WireGuard socket")
                        }
                        break
                    }

                    clientAddress.set(packet.socketAddress)
                    val payload = packet.copyData()
                    try {
                        val outbound = DatagramPacket(payload, payload.size, remote)
                        remoteSocket.send(outbound)
                    } catch (e: IOException) {
                        if (isActive) {
                            Timber.w(e, "Failed to forward packet to remote endpoint")
                        }
                        break
                    }
                }
                close()
            }

        remoteToUdpJob =
            scope.launch {
                val buffer = ByteArray(65_535)
                while (isActive) {
                    val packet = DatagramPacket(buffer, buffer.size)
                    try {
                        remoteSocket.receive(packet)
                    } catch (e: SocketException) {
                        if (isActive) {
                            Timber.w(e, "Failed to receive packet from remote endpoint")
                        }
                        break
                    }

                    val target = clientAddress.get()
                    if (target != null) {
                        val payload = packet.copyData()
                        val outbound = DatagramPacket(payload, payload.size)
                        outbound.socketAddress = target
                        try {
                            localSocket.send(outbound)
                        } catch (e: IOException) {
                            if (isActive) {
                                Timber.w(e, "Failed to deliver packet to local WireGuard socket")
                            }
                            break
                        }
                    }
                }
                close()
            }
    }

    private fun DatagramPacket.copyData(): ByteArray {
        val payload = ByteArray(length)
        System.arraycopy(data, offset, payload, 0, length)
        return payload
    }

    override fun close() {
        if (closed.compareAndSet(false, true)) {
            try {
                udpToRemoteJob?.cancel()
                remoteToUdpJob?.cancel()
            } finally {
                if (!localSocket.isClosed) {
                    runCatching { localSocket.close() }
                }
                runCatching { remoteSocket.close() }
                scope.cancel()
                started.set(false)
            }
        }
    }
}
