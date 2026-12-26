package com.aegisops.mockllm.controller;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@SpringBootTest
@AutoConfigureMockMvc
class MockChatControllerTest {

    @Autowired
    private MockMvc mockMvc;

    @BeforeEach
    void resetChaos() throws Exception {
        mockMvc.perform(post("/mock/chaos/reset")).andExpect(status().isOk());
    }

    @Test
    void shouldEmitToolCallOnFirstTurnAndFinalDiagnosisAfterToolResult() throws Exception {
        String turn1 = """
                {
                  "model": "aegis-mock-v1",
                  "messages": [
                    {"role": "user", "content": "zhiguang-community Redis hotspot key spike"}
                  ]
                }
                """;
        mockMvc.perform(post("/v1/chat/completions")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(turn1))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.choices[0].finish_reason").value("tool_calls"))
                .andExpect(jsonPath("$.choices[0].message.tool_calls[0].function.name").value("query_redis_diagnostics"));

        String turn2 = """
                {
                  "model": "aegis-mock-v1",
                  "messages": [
                    {"role": "user", "content": "zhiguang-community Redis hotspot key spike"},
                    {"role": "tool", "tool_call_id": "call_redis_1", "content": "hotKey=post:like:cnt:9527 qps=18200"}
                  ]
                }
                """;
        mockMvc.perform(post("/v1/chat/completions")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(turn2))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.choices[0].finish_reason").value("stop"))
                .andExpect(jsonPath("$.choices[0].message.content").isString());
    }

    @Test
    void shouldReturn429WhenChaosInjected() throws Exception {
        String req = """
                {
                  "model": "aegis-mock-v1",
                  "messages": [{"role": "user", "content": "test"}]
                }
                """;
        mockMvc.perform(post("/v1/chat/completions")
                        .header("X-Mock-Fail-429", "true")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(req))
                .andExpect(status().isTooManyRequests())
                .andExpect(header().exists("Retry-After"));
    }
}
