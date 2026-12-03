package io.kestra.storage.azure;

import java.net.Proxy;

import io.kestra.core.models.annotations.PluginProperty;

import io.swagger.v3.oas.annotations.media.Schema;
import lombok.Builder;
import lombok.Getter;
import lombok.ToString;
import lombok.extern.jackson.Jacksonized;

@Getter
@Builder(toBuilder = true)
@Jacksonized
@ToString
public class ProxyConfiguration {

    @Schema(
        title = "Proxy type",
        description = "`HTTP` for an HTTP proxy (CONNECT tunnel), `SOCKS` for a SOCKS5 proxy. `DIRECT` disables the proxy."
    )
    @PluginProperty(group = "connection")
    @Builder.Default
    private Proxy.Type type = Proxy.Type.HTTP;

    @Schema(
        title = "Proxy address",
        description = "Host name or IP address of the proxy server."
    )
    @PluginProperty(group = "connection")
    private String address;

    @Schema(
        title = "Proxy port",
        description = "Port of the proxy server."
    )
    @PluginProperty(group = "connection")
    private Integer port;

    @Schema(
        title = "Proxy username",
        description = "Username for proxy authentication (Basic). Must be set together with the password."
    )
    @PluginProperty(group = "connection")
    private String username;

    @Schema(
        title = "Proxy password",
        description = "Password for proxy authentication (Basic). Must be set together with the username."
    )
    @PluginProperty(group = "connection", secret = true)
    @ToString.Exclude
    private String password;

    @Schema(
        title = "Non-proxy hosts",
        description = """
            Hosts that bypass the proxy, separated by `|` (same syntax as the JVM `http.nonProxyHosts` property, `*` wildcards allowed, e.g. `*.internal.example.com|10.0.0.1`).
            Local identity endpoints (`169.254.169.254`, `localhost`, `127.0.0.1`) always bypass the proxy.
            """
    )
    @PluginProperty(group = "connection")
    private String nonProxyHosts;
}
