package io.kestra.storage.azure;

import java.util.Map;

import org.junit.jupiter.api.Test;

import io.kestra.core.docs.JsonSchemaGenerator;
import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.storages.StorageInterface;

import jakarta.inject.Inject;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.hasKey;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;

@KestraTest
class AzureStorageSchemaTest {
    @Inject
    private JsonSchemaGenerator jsonSchemaGenerator;

    @SuppressWarnings("unchecked")
    @Test
    void schema() {
        var schema = jsonSchemaGenerator.properties(StorageInterface.class, AzureStorage.class);

        var properties = (Map<String, Object>) schema.get("properties");
        assertThat(properties, hasKey("connectionString"));
        assertThat(properties, not(hasKey("blobContainerClient")));
        assertThat(properties, hasKey("proxy"));

        var defs = (Map<String, Object>) schema.get("$defs");
        var proxyProperties = (Map<String, Object>) ((Map<String, Object>) defs.get(ProxyConfiguration.class.getName())).get("properties");
        var password = (Map<String, Object>) proxyProperties.get("password");
        assertThat(password.get("$secret"), is(true));
    }
}
