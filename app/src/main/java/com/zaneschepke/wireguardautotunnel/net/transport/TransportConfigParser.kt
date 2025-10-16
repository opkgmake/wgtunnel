package com.zaneschepke.wireguardautotunnel.net.transport

import java.net.InetSocketAddress
import java.net.URI

object TransportConfigParser {

    data class TcpEndpoint(val host: String, val port: Int) {
        fun toSocketAddress(): InetSocketAddress = InetSocketAddress(host, port)
    }

    private val endpointRegex = Regex("""(?im)^(\s*Endpoint\s*=\s*)(.+)$""")

    fun findTcpEndpoint(configText: String): TcpEndpoint? {
        endpointRegex.findAll(configText).forEach { match ->
            val value = match.groupValues[2].cleanValue()
            parseTcpEndpoint(value)?.let { return it }
        }
        return null
    }

    fun rewritePeerEndpoints(configText: String, newEndpoint: String): String {
        return endpointRegex.replace(configText) { match ->
            val prefix = match.groupValues[1]
            "$prefix$newEndpoint"
        }
    }

    fun firstEndpointValue(configText: String): String? {
        return endpointRegex.find(configText)?.groupValues?.getOrNull(2)?.cleanValue()
    }

    private fun String.cleanValue(): String {
        return this.substringBefore("#")
            .substringBefore(";")
            .trim()
    }

    private fun parseTcpEndpoint(value: String): TcpEndpoint? {
        if (!value.startsWith("tcp://", ignoreCase = true)) return null
        val uri = runCatching { URI(value) }.getOrNull() ?: return null
        val host = uri.host ?: return null
        val port = if (uri.port != -1) uri.port else return null
        return TcpEndpoint(host, port)
    }
}
