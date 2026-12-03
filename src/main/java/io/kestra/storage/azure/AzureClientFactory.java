package io.kestra.storage.azure;

import java.net.InetSocketAddress;
import java.net.Proxy;
import java.util.Optional;

import org.apache.commons.lang3.StringUtils;

import com.azure.core.credential.AzureNamedKeyCredential;
import com.azure.core.http.HttpClient;
import com.azure.core.http.ProxyOptions;
import com.azure.core.http.netty.NettyAsyncHttpClientBuilder;
import com.azure.identity.DefaultAzureCredential;
import com.azure.identity.DefaultAzureCredentialBuilder;
import com.azure.storage.blob.*;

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
     *
     * @return empty when no proxy is configured or its type is {@code DIRECT}.
     */
    static Optional<HttpClient> proxyHttpClient(AzureConfig config) {
        ProxyConfiguration proxy = config.getProxy();
        if (proxy == null || proxy.getType() == Proxy.Type.DIRECT) {
            return Optional.empty();
        }

        return Optional.of(new NettyAsyncHttpClientBuilder().proxy(proxyOptions(proxy)).build());
    }

    static ProxyOptions proxyOptions(ProxyConfiguration proxy) {
        if (StringUtils.isBlank(proxy.getAddress()) || proxy.getPort() == null || proxy.getPort() < 1 || proxy.getPort() > 65535) {
            throw new IllegalArgumentException("kestra.storage.azure.proxy.address and port (1-65535) are required when a proxy is configured");
        }

        boolean hasUsername = StringUtils.isNotBlank(proxy.getUsername());
        boolean hasPassword = StringUtils.isNotBlank(proxy.getPassword());
        if (hasUsername != hasPassword) {
            throw new IllegalArgumentException("kestra.storage.azure.proxy.username and password must be set together");
        }

        ProxyOptions options = new ProxyOptions(
            proxy.getType() == Proxy.Type.SOCKS ? ProxyOptions.Type.SOCKS5 : ProxyOptions.Type.HTTP,
            new InetSocketAddress(proxy.getAddress(), proxy.getPort())
        );
        if (hasUsername) {
            options.setCredentials(proxy.getUsername(), proxy.getPassword());
        }

        String nonProxyHosts = StringUtils.isBlank(proxy.getNonProxyHosts())
            ? LOCAL_NON_PROXY_HOSTS
            : LOCAL_NON_PROXY_HOSTS + "|" + proxy.getNonProxyHosts();
        return options.setNonProxyHosts(nonProxyHosts);
    }
}
