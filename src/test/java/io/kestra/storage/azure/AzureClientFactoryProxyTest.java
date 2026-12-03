package io.kestra.storage.azure;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.InetAddress;
import java.net.Proxy;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.azure.core.http.HttpClient;
import com.azure.core.http.HttpMethod;
import com.azure.core.http.HttpRequest;
import com.azure.core.http.ProxyOptions;
import com.azure.core.util.Context;

import io.kestra.core.serializers.JacksonMapper;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AzureClientFactoryProxyTest {
    private static final String USER = "kestra";
    private static final String PASSWORD = "s3cr3t-p4ss";
    private static final String EXPECTED_AUTH = "Basic " + Base64.getEncoder()
        .encodeToString((USER + ":" + PASSWORD).getBytes(StandardCharsets.UTF_8));

    private ServerSocket proxySocket;
    private ServerSocket stubSocket;
    // one entry per request received: the Proxy-Authorization header value, or null, prefixed by the request line
    private final List<String> proxyRequests = new CopyOnWriteArrayList<>();
    private final List<String> stubRequests = new CopyOnWriteArrayList<>();

    @BeforeEach
    void setUp() throws IOException {
        proxySocket = new ServerSocket(0, 50, InetAddress.getByName("127.0.0.1"));
        stubSocket = new ServerSocket(0, 50, InetAddress.getByName("127.0.0.1"));
        startServer(proxySocket, true);
        startServer(stubSocket, false);
    }

    @AfterEach
    void tearDown() throws IOException {
        proxySocket.close();
        stubSocket.close();
    }

    @Test
    void shouldAuthenticateAgainstProxyAfter407() {
        HttpClient client = AzureClientFactory.proxyHttpClient(config(proxy(null))).orElseThrow();

        assertThrows(
            Exception.class, () -> client.sendSync(
                new HttpRequest(HttpMethod.GET, "https://acct.blob.core.windows.net/"), Context.NONE
            )
        );

        assertTrue(proxyRequests.size() >= 2, "expected a 407 round trip, got " + proxyRequests);
        assertTrue(proxyRequests.get(0).startsWith("CONNECT acct.blob.core.windows.net:443"), proxyRequests.get(0));
        assertTrue(proxyRequests.get(0).endsWith("|null"), "first CONNECT must be unauthenticated");
        assertTrue(proxyRequests.stream().anyMatch(r -> r.endsWith("|" + EXPECTED_AUTH)));
    }

    @Test
    void shouldBypassProxyForNonProxyHosts() {
        // 127.0.0.1 is always a non-proxy host, user hosts are appended
        HttpClient client = AzureClientFactory.proxyHttpClient(config(proxy("*.internal.example.com"))).orElseThrow();

        var response = client.sendSync(
            new HttpRequest(HttpMethod.GET, "http://127.0.0.1:" + stubSocket.getLocalPort() + "/"), Context.NONE
        );

        assertEquals(200, response.getStatusCode());
        assertTrue(proxyRequests.isEmpty(), "proxy must not be used: " + proxyRequests);
        assertFalse(stubRequests.isEmpty());
    }

    @Test
    void shouldNotBuildClientWithoutProxyOrWhenDirect() {
        assertTrue(AzureClientFactory.proxyHttpClient(config(null)).isEmpty());
        assertTrue(AzureClientFactory.proxyHttpClient(config(proxy(null).toBuilder().type(Proxy.Type.DIRECT).build())).isEmpty());
    }

    @Test
    void shouldRejectIncompleteProxyWithoutLeakingPassword() {
        var noAddress = proxy(null).toBuilder().address(null).build();
        var ex = assertThrows(IllegalArgumentException.class, () -> AzureClientFactory.proxyHttpClient(config(noAddress)));
        assertTrue(ex.getMessage().contains("kestra.storage.azure.proxy.address"));
        assertFalse(ex.getMessage().contains(PASSWORD));

        var noPort = proxy(null).toBuilder().port(null).build();
        assertThrows(IllegalArgumentException.class, () -> AzureClientFactory.proxyHttpClient(config(noPort)));

        var onlyPassword = proxy(null).toBuilder().username(null).build();
        var ex2 = assertThrows(IllegalArgumentException.class, () -> AzureClientFactory.proxyHttpClient(config(onlyPassword)));
        assertFalse(ex2.getMessage().contains(PASSWORD));
    }

    @Test
    void shouldAlwaysExcludeLocalIdentityEndpoints() {
        ProxyOptions options = AzureClientFactory.proxyOptions(proxy("foo.example.com"));
        // ProxyOptions stores the hosts as a regex, with each host quoted
        assertEquals(
            "(169\\.254\\.169\\.254)|(localhost)|(127\\.0\\.0\\.1)|(foo\\.example\\.com)",
            options.getNonProxyHosts()
        );
        assertEquals(
            "(169\\.254\\.169\\.254)|(localhost)|(127\\.0\\.0\\.1)",
            AzureClientFactory.proxyOptions(proxy(null)).getNonProxyHosts()
        );
    }

    @Test
    void shouldNotExposePasswordInToString() {
        assertFalse(proxy(null).toString().contains(PASSWORD));
    }

    @Test
    void shouldBindNestedProxyConfiguration() {
        var map = Map.<String, Object> of(
            "endpoint", "https://acct.blob.core.windows.net",
            "container", "c",
            "proxy", Map.of(
                "address", "proxy.example.com",
                "port", 3128,
                "username", USER,
                "password", PASSWORD,
                "nonProxyHosts", "foo.example.com"
            )
        );

        AzureStorage storage = JacksonMapper.ofJson().convertValue(map, AzureStorage.class);

        assertNotNull(storage.getProxy());
        assertEquals(Proxy.Type.HTTP, storage.getProxy().getType());
        assertEquals("proxy.example.com", storage.getProxy().getAddress());
        assertEquals(3128, storage.getProxy().getPort());
        assertEquals(USER, storage.getProxy().getUsername());
        assertEquals(PASSWORD, storage.getProxy().getPassword());
        assertEquals("foo.example.com", storage.getProxy().getNonProxyHosts());
        assertFalse(storage.toString().contains(PASSWORD));
    }

    private ProxyConfiguration proxy(String nonProxyHosts) {
        return ProxyConfiguration.builder()
            .address("127.0.0.1")
            .port(proxySocket.getLocalPort())
            .username(USER)
            .password(PASSWORD)
            .nonProxyHosts(nonProxyHosts)
            .build();
    }

    private AzureConfig config(ProxyConfiguration proxy) {
        return AzureStorage.builder()
            .endpoint("https://acct.blob.core.windows.net")
            .container("c")
            .proxy(proxy)
            .build();
    }

    /** Minimal HTTP server: as a proxy it answers 407 until the expected Proxy-Authorization shows up. */
    private void startServer(ServerSocket server, boolean asProxy) {
        Thread acceptor = new Thread(() ->
        {
            while (!server.isClosed()) {
                try {
                    Socket socket = server.accept();
                    Thread handler = new Thread(() -> handle(socket, asProxy));
                    handler.setDaemon(true);
                    handler.start();
                } catch (IOException e) {
                    return;
                }
            }
        });
        acceptor.setDaemon(true);
        acceptor.start();
    }

    private void handle(Socket socket, boolean asProxy) {
        try (socket) {
            socket.setSoTimeout((int) Duration.ofSeconds(10).toMillis());
            var reader = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.ISO_8859_1));
            while (true) {
                String requestLine = reader.readLine();
                if (requestLine == null) {
                    return;
                }
                String auth = null;
                String header;
                while ((header = reader.readLine()) != null && !header.isEmpty()) {
                    if (header.toLowerCase().startsWith("proxy-authorization:")) {
                        auth = header.substring(header.indexOf(':') + 1).trim();
                    }
                }

                if (!asProxy) {
                    stubRequests.add(requestLine);
                    socket.getOutputStream().write("HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".getBytes(StandardCharsets.ISO_8859_1));
                    socket.getOutputStream().flush();
                    return;
                }

                proxyRequests.add(requestLine + "|" + auth);
                if (EXPECTED_AUTH.equals(auth)) {
                    // authenticated: stop here, the client fails the tunnel which is all the test needs
                    return;
                }
                socket.getOutputStream().write(
                    ("HTTP/1.1 407 Proxy Authentication Required\r\nProxy-Authenticate: Basic realm=\"test\"\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                        .getBytes(StandardCharsets.ISO_8859_1)
                );
                socket.getOutputStream().flush();
                // like squid, close after the challenge: the client reconnects with credentials
                return;
            }
        } catch (IOException ignored) {
            // client closed the connection
        }
    }
}
