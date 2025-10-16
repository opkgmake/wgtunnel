package com.zaneschepke.wireguardautotunnel.net.transport

import java.io.Closeable
import java.net.InetSocketAddress

interface Transport : Closeable {
    fun start(): Boolean
    fun localUdpAddr(): InetSocketAddress
}
