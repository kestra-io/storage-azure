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
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.azure.core.http.HttpMethod;
import com.azure.core.http.HttpRequest;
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
    void shouldSendCredentialsPreemptivelyOnFirstConnect() {
        var client = AzureClientFactory.proxyHttpClient(config(proxy(null))).orElseThrow();

        assertThrows(
            Exception.class, () -> client.sendSync(
                new HttpRequest(HttpMethod.GET, "https://acct.blob.core.windows.net/"), Context.NONE
            )
        );

        assertFalse(proxyRequests.isEmpty());
        assertTrue(proxyRequests.getFirst().startsWith("CONNECT acct.blob.core.windows.net:443"), proxyRequests.getFirst());
        assertTrue(proxyRequests.getFirst().endsWith("|" + EXPECTED_AUTH), "first CONNECT must carry credentials: " + proxyRequests.getFirst());
        assertTrue(proxyRequests.stream().noneMatch(r -> !r.startsWith("CONNECT")), "no plain request may reach the proxy: " + proxyRequests);
    }

    @Test
    void shouldSurface407WhenPasswordIsWrong() {
        var client = AzureClientFactory.proxyHttpClient(config(proxy(null).toBuilder().password("wrong-pass").build())).orElseThrow();

        var ex = assertThrows(
            Exception.class, () -> client.sendSync(
                new HttpRequest(HttpMethod.GET, "https://acct.blob.core.windows.net/"), Context.NONE
            )
        );

        var chain = new StringBuilder();
        for (Throwable t = ex; t != null; t = t.getCause()) {
            chain.append(t.getMessage()).append('\n');
        }
        assertTrue(chain.toString().contains("407"), chain.toString());
        assertFalse(chain.toString().contains("wrong-pass"));
        assertTrue(proxyRequests.stream().noneMatch(r -> !r.startsWith("CONNECT")), proxyRequests.toString());
    }

    @Test
    void shouldBypassProxyForNonProxyHosts() {
        // 127.0.0.1 is always a non-proxy host, user hosts are appended
        var client = AzureClientFactory.proxyHttpClient(config(proxy("*.internal.example.com"))).orElseThrow();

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
    void shouldConvertNonProxyHostsToRegex() {
        var regex = Pattern.compile(AzureClientFactory.nonProxyHostsRegex("*.internal.corp|foo.example.com"));

        for (String direct : List.of("169.254.169.254", "localhost", "127.0.0.1", "a.internal.corp", "foo.example.com")) {
            assertTrue(regex.matcher(direct).matches(), direct);
        }
        for (String proxied : List.of("acct.blob.core.windows.net", "internal.corp.evil.com", "fooXexample.com", "169x254x169x254")) {
            assertFalse(regex.matcher(proxied).matches(), proxied);
        }
        assertTrue(Pattern.compile(AzureClientFactory.nonProxyHostsRegex(null)).matcher("localhost").matches());
    }

    @Test
    void shouldSpeakSocks5WithUsernamePasswordMethod() throws Exception {
        try (var socks = new ServerSocket(0, 50, InetAddress.getByName("127.0.0.1"))) {
            var greeting = new CompletableFuture<byte[]>();
            var acceptor = new Thread(() ->
            {
                try (var socket = socks.accept()) {
                    socket.setSoTimeout((int) Duration.ofSeconds(10).toMillis());
                    var in = socket.getInputStream();
                    var header = in.readNBytes(2);
                    var methods = in.readNBytes(header[1]);
                    var received = new byte[2 + methods.length];
                    System.arraycopy(header, 0, received, 0, 2);
                    System.arraycopy(methods, 0, received, 2, methods.length);
                    greeting.complete(received);
                } catch (Exception e) {
                    greeting.completeExceptionally(e);
                }
            });
            acceptor.setDaemon(true);
            acceptor.start();

            var proxy = proxy(null).toBuilder().type(Proxy.Type.SOCKS).port(socks.getLocalPort()).build();
            var client = AzureClientFactory.proxyHttpClient(config(proxy)).orElseThrow();

            // the "proxy" closes right after the greeting, so the request must fail
            assertThrows(
                Exception.class, () -> client.sendSync(
                    new HttpRequest(HttpMethod.GET, "https://acct.blob.core.windows.net/"), Context.NONE
                )
            );

            var bytes = greeting.get(10, TimeUnit.SECONDS);
            assertEquals(0x05, bytes[0], "first byte must be the SOCKS5 version");
            var offered = new ArrayList<Byte>();
            for (int i = 2; i < bytes.length; i++) {
                offered.add(bytes[i]);
            }
            assertTrue(offered.contains((byte) 0x02), "username/password method must be offered: " + offered);
        }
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

        var storage = JacksonMapper.ofJson().convertValue(map, AzureStorage.class);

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
        var acceptor = new Thread(() ->
        {
            while (!server.isClosed()) {
                try {
                    var socket = server.accept();
                    var handler = new Thread(() -> handle(socket, asProxy));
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
                var requestLine = reader.readLine();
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
                var out = socket.getOutputStream();
                if (!requestLine.startsWith("CONNECT")) {
                    // like squid: a plain request on a proxy connection is rejected
                    out.write("HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n".getBytes(StandardCharsets.ISO_8859_1));
                    out.flush();
                    continue;
                }
                if (EXPECTED_AUTH.equals(auth)) {
                    // authenticated: stop here, the client fails the tunnel which is all the test needs
                    return;
                }
                // like squid: keep the connection open after the 407
                out.write(
                    "HTTP/1.1 407 Proxy Authentication Required\r\nProxy-Authenticate: Basic realm=\"qa\"\r\nContent-Length: 0\r\nProxy-Connection: keep-alive\r\n\r\n"
                        .getBytes(StandardCharsets.ISO_8859_1)
                );
                out.flush();
            }
        } catch (IOException ignored) {
            // client closed the connection
        }
    }
}
