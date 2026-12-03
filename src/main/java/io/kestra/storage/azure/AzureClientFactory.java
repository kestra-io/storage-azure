package io.kestra.storage.azure;

import java.net.Proxy;
import java.util.Arrays;
import java.util.Optional;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import org.apache.commons.lang3.StringUtils;

import com.azure.core.credential.AzureNamedKeyCredential;
import com.azure.core.http.HttpClient;
import com.azure.core.http.netty.NettyAsyncHttpClientBuilder;
import com.azure.core.util.Configuration;
import com.azure.identity.DefaultAzureCredential;
import com.azure.identity.DefaultAzureCredentialBuilder;
import com.azure.storage.blob.*;

import reactor.netty.transport.ProxyProvider;

public final class AzureClientFactory {

    // Local identity endpoints (IMDS, App Service, Azure Arc) must never go through the proxy.
    static final String LOCAL_NON_PROXY_HOSTS = "169.254.169.254|localhost|127.0.0.1";

    public static BlobContainerClient of(final AzureConfig config) {
        BlobServiceClientBuilder builder = new BlobServiceClientBuilder()
            .endpoint(config.getEndpoint());

        // One client shared by blob calls and token calls so both use the proxy
        Optional<HttpClient> httpClient = proxyHttpClient(config);
        httpClient.ifPresent(builder::httpClient);

        if (config.getConnectionString() != null) {
            builder.connectionString(config.getConnectionString());
        } else if (config.getSharedKeyAccountName() != null && config.getSharedKeyAccountAccessKey() != null) {
            builder.credential(
                new AzureNamedKeyCredential(
                    config.getSharedKeyAccountName(),
                    config.getSharedKeyAccountAccessKey()
                )
            );
        } else if (config.getSasToken() != null) {
            builder.sasToken(config.getSasToken());
        } else {
            builder.credential(getDefaultAzureCredential(config, httpClient));
        }

        BlobServiceClient blobServiceClient = builder.buildClient();

        return blobServiceClient.getBlobContainerClient(config.getContainer());
    }

    /**
     * Static method for constructing a DefaultAzureCredential for the given config.
     *
     * @param config The {@link AzureConfig} config.
     * @param httpClient The optional proxied {@link HttpClient} used for token calls.
     * @return a new {@link DefaultAzureCredential} instance.
     */
    private static DefaultAzureCredential getDefaultAzureCredential(AzureConfig config, Optional<HttpClient> httpClient) {
        DefaultAzureCredentialBuilder defaultAzureCredentialBuilder = new DefaultAzureCredentialBuilder();

        httpClient.ifPresent(defaultAzureCredentialBuilder::httpClient);

        //region Configure ManagedIdentityCredential
        if (config.getManagedIdentityClientId() != null) {
            defaultAzureCredentialBuilder = defaultAzureCredentialBuilder
                .managedIdentityClientId(config.getManagedIdentityClientId());
        }

        if (config.getManagedIdentityResourceId() != null) {
            defaultAzureCredentialBuilder
                .managedIdentityResourceId(config.getManagedIdentityResourceId());
        }

        if (config.getAdditionallyAllowedTenants() != null) {
            defaultAzureCredentialBuilder
                .additionallyAllowedTenants(config.getAdditionallyAllowedTenants());
        }

        // endregion

        //region Configure WorkloadIdentityClientId
        if (config.getWorkloadIdentityClientId() != null) {
            defaultAzureCredentialBuilder
                .workloadIdentityClientId(config.getWorkloadIdentityClientId());
        }
        // endregion

        return defaultAzureCredentialBuilder.build();
    }

    /**
     * Builds an {@link HttpClient} routed through the configured proxy.
     * <p>
     * Goes through reactor-netty's proxy support rather than Azure's {@link com.azure.core.http.ProxyOptions}:
     * Netty's handler sends the Basic credentials on the very first CONNECT, whereas Azure's is challenge-based
     * and writes the request on the connection a proxy such as squid keeps open after a 407.
     *
     * @return empty when no proxy is configured or its type is {@code DIRECT}.
     */
    static Optional<HttpClient> proxyHttpClient(AzureConfig config) {
        ProxyConfiguration proxy = config.getProxy();
        if (proxy == null || proxy.getType() == Proxy.Type.DIRECT) {
            return Optional.empty();
        }

        validate(proxy);
        boolean authenticated = StringUtils.isNotBlank(proxy.getUsername());
        String nonProxyHosts = nonProxyHostsRegex(proxy.getNonProxyHosts());

        reactor.netty.http.client.HttpClient reactorClient = reactor.netty.http.client.HttpClient.create()
            .proxy(spec ->
            {
                var builder = spec
                    .type(proxy.getType() == Proxy.Type.SOCKS ? ProxyProvider.Proxy.SOCKS5 : ProxyProvider.Proxy.HTTP)
                    .host(proxy.getAddress())
                    .port(proxy.getPort())
                    .nonProxyHosts(nonProxyHosts);
                if (authenticated) {
                    builder.username(proxy.getUsername()).password(user -> proxy.getPassword());
                }
            });

        // Configuration.NONE: env / JVM proxy settings must not override the explicit configuration
        return Optional.of(new NettyAsyncHttpClientBuilder(reactorClient).configuration(Configuration.NONE).build());
    }

    private static void validate(ProxyConfiguration proxy) {
        if (StringUtils.isBlank(proxy.getAddress()) || proxy.getPort() == null || proxy.getPort() < 1 || proxy.getPort() > 65535) {
            throw new IllegalArgumentException("kestra.storage.azure.proxy.address and port (1-65535) are required when a proxy is configured");
        }

        if (StringUtils.isNotBlank(proxy.getUsername()) != StringUtils.isNotBlank(proxy.getPassword())) {
            throw new IllegalArgumentException("kestra.storage.azure.proxy.username and password must be set together");
        }
    }

    /**
     * Converts the JVM-style {@code |}-separated globs ({@code *} wildcard) plus the always-bypassed local
     * identity endpoints into the anchored regex expected by reactor-netty.
     */
    static String nonProxyHostsRegex(String userHosts) {
        String hosts = StringUtils.isBlank(userHosts) ? LOCAL_NON_PROXY_HOSTS : LOCAL_NON_PROXY_HOSTS + "|" + userHosts;
        return Arrays.stream(hosts.split("\\|"))
            .map(String::trim)
            .filter(StringUtils::isNotEmpty)
            .map(
                glob -> "(" + Arrays.stream(glob.split("\\*", -1))
                    .map(part -> part.isEmpty() ? "" : Pattern.quote(part))
                    .collect(Collectors.joining(".*")) + ")"
            )
            .collect(Collectors.joining("|"));
    }
}
