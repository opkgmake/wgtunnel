package com.zaneschepke.wireguardautotunnel.net.transport

import java.io.DataInputStream
import java.io.DataOutputStream

object TcpFraming {
    fun writePacket(out: DataOutputStream, packet: ByteArray) {
        out.writeInt(packet.size)
        out.write(packet)
        out.flush()
    }

    fun readPacket(`in`: DataInputStream): ByteArray? {
        val len = runCatching { `in`.readInt() }.getOrNull() ?: return null
        if (len <= 0 || len > 262_144) return null
        return ByteArray(len).also { `in`.readFully(it) }
    }
}
