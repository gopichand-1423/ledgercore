package com.ledgercore;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.test.web.servlet.MockMvc;
import org.yaml.snakeyaml.Yaml;

/** Web slice only, so it needs no Docker. Naming a non-controller keeps the API controllers out. */
@WebMvcTest(controllers = OpenApiSpecTest.NoControllers.class)
class OpenApiSpecTest {

    static final class NoControllers {
    }

    @Autowired
    MockMvc mvc;

    @Test
    void servesSpecWithCorePaths() throws Exception {
        String body = mvc.perform(get("/v3/api-docs.yaml"))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString(StandardCharsets.UTF_8);

        Map<String, Object> spec = new Yaml().load(body);
        assertThat(spec.get("openapi")).isEqualTo("3.1.0");
        Map<?, ?> paths = (Map<?, ?>) spec.get("paths");
        assertThat(paths.containsKey("/api/v1/accounts")).isTrue();
        assertThat(paths.containsKey("/api/v1/journal-entries")).isTrue();
        assertThat(paths.containsKey("/api/v1/reconciliation/runs")).isTrue();
    }

    @Test
    void servesSwaggerUiPage() throws Exception {
        mvc.perform(get("/swagger-ui.html")).andExpect(status().isOk());
    }
}
