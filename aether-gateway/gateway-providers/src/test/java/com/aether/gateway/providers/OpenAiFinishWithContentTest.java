package com.aether.gateway.providers;

import com.aether.gateway.core.domain.ChatCompletionRequest;
import com.aether.gateway.core.domain.ChatMessage;
import com.aether.gateway.core.domain.ProviderResponse.StreamChunk;
import com.aether.gateway.core.domain.ProviderStreamException;
import com.aether.gateway.core.domain.ToolCallDelta;
import com.aether.gateway.core.domain.Usage;
import okhttp3.mockwebserver.MockResponse;
import okhttp3.mockwebserver.MockWebServer;
import okhttp3.mockwebserver.SocketPolicy;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.web.client.RestClient;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.adapter.JdkFlowAdapter;
import reactor.core.publisher.Flux;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A server that speaks OpenAI's format may give the finish reason in a
 * chunk that has content. That content is the reader's at once, and only
 * the end of the answer waits for the usage.
 */
class OpenAiFinishWithContentTest {

    private static final String FIRST = "{\"id\":\"c1\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"a\"},\"finish_reason\":null}]}";
    private static final String FINISH = "{\"id\":\"c1\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"LASTTEXT\"},\"finish_reason\":\"stop\"}]}";
    private static final String EMPTY_FINISH = "{\"id\":\"c1\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}";
    private static final String TOOL_CALL_FINISH = "{\"id\":\"c1\",\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call_a\","
            + "\"type\":\"function\",\"function\":{\"name\":\"get_time\",\"arguments\":\"{}\"}}]},\"finish_reason\":\"tool_calls\"}]}";
    private static final String BLOCKED = "{\"id\":\"c1\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"content_filter\"}]}";
    private static final String USAGE = "{\"id\":\"c1\",\"choices\":[],\"usage\":{\"prompt_tokens\":8,\"completion_tokens\":2,\"total_tokens\":10}}";

    private final MockWebServer server = new MockWebServer();

    @AfterEach
    void stop() throws IOException {
        server.close();
    }

    private static MockResponse endingWell(String... events) {
        return new MockResponse().setHeader("Content-Type", "text/event-stream").setBody("data: " + String.join("\n\ndata: ", events) + "\n\n");
    }

    private static MockResponse promisingMore(SocketPolicy policy, String... events) {
        MockResponse response = endingWell(events);
        return response.setHeader("Content-Length", response.getBody().size() + 1_000).setSocketPolicy(policy);
    }

    private Flux<StreamChunk> stream(String type, MockResponse response) {
        server.enqueue(response);
        String url = "http://localhost:" + server.getPort();
        var adapter = UpstreamFailureFixtures.all().stream().filter(fixture -> fixture.type().equals(type)).findFirst().orElseThrow()
                .adapter(url, RestClient.builder(), WebClient.builder());
        return JdkFlowAdapter.flowPublisherToFlux(adapter.invokeStreaming(
                new ChatCompletionRequest(UpstreamFailureFixtures.MODEL, List.of(new ChatMessage("user", "hello")), true)));
    }

    /** What arrives before the failure that ends the stream. */
    private List<StreamChunk> beforeTheFailure(String type, MockResponse response) {
        List<StreamChunk> chunks = new ArrayList<>();
        assertThatThrownBy(() -> stream(type, response).doOnNext(chunks::add).blockLast(Duration.ofSeconds(20)))
                .isInstanceOf(ProviderStreamException.class);
        return chunks;
    }

    @ParameterizedTest
    @ValueSource(strings = {"openai", "azure-openai", "mock"})
    void theContentArrivesAtOnceWhenTheConnectionStaysOpen(String type) {
        StreamChunk text = stream(type, promisingMore(SocketPolicy.KEEP_OPEN, FINISH)).blockFirst(Duration.ofSeconds(20));
        StreamChunk toolCall = stream(type, promisingMore(SocketPolicy.KEEP_OPEN, TOOL_CALL_FINISH)).blockFirst(Duration.ofSeconds(20));

        assertThat(text).isEqualTo(new StreamChunk(text.id(), 0, "LASTTEXT", false));
        assertThat(toolCall).isEqualTo(new StreamChunk(toolCall.id(), 0, "", false,
                List.of(new ToolCallDelta(0, "call_a", "get_time", "{}")), null));
    }

    @ParameterizedTest
    @ValueSource(strings = {"openai", "azure-openai", "mock"})
    void theLastChunkIsEmptyAndHasTheFinishReasonAndTheUsage(String type) {
        List<StreamChunk> chunks = stream(type, endingWell(FIRST, FINISH, USAGE, "[DONE]")).collectList().block(Duration.ofSeconds(20));

        String id = chunks.getFirst().id();
        assertThat(chunks).containsExactly(new StreamChunk(id, 0, "a", false), new StreamChunk(id, 1, "LASTTEXT", false),
                new StreamChunk(id, 2, "", true, List.of(), "stop", Usage.of(8, 2)));
    }

    @ParameterizedTest
    @ValueSource(strings = {"openai", "azure-openai", "mock"})
    void theWholeAnswerArrivesBeforeTheFailureThatFollowsIt(String type) {
        List<MockResponse> failing = List.of(
                promisingMore(SocketPolicy.DISCONNECT_AT_END, FIRST, FINISH, USAGE),
                endingWell(FIRST, FINISH, USAGE, "{\"id\": broken"),
                endingWell(FIRST, FINISH, USAGE, "{\"error\":{\"code\":500,\"message\":\"it broke\"}}"));

        assertThat(failing).allSatisfy(response -> {
            List<StreamChunk> chunks = beforeTheFailure(type, response);

            String id = chunks.getFirst().id();
            assertThat(chunks).containsExactly(new StreamChunk(id, 0, "a", false), new StreamChunk(id, 1, "LASTTEXT", false),
                    new StreamChunk(id, 2, "", true, List.of(), "stop", Usage.of(8, 2)));
        });
    }

    @ParameterizedTest
    @ValueSource(strings = {"openai", "azure-openai", "mock"})
    void aFailureComesAloneWhenTheAnswerHadNothingInItOrWasBlocked(String type) {
        assertThat(beforeTheFailure(type, promisingMore(SocketPolicy.DISCONNECT_AT_END, EMPTY_FINISH))).isEmpty();
        assertThat(beforeTheFailure(type, promisingMore(SocketPolicy.DISCONNECT_AT_END, FIRST, BLOCKED)))
                .extracting(StreamChunk::last).containsExactly(false);
    }
}
