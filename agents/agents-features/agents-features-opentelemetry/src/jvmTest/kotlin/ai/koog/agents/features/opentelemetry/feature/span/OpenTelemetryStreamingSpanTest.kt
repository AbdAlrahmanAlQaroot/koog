package ai.koog.agents.features.opentelemetry.feature.span

import ai.koog.agents.core.agent.functionalStrategy
import ai.koog.agents.core.dsl.builder.node
import ai.koog.agents.core.dsl.builder.strategy
import ai.koog.agents.features.opentelemetry.OpenTelemetryTestAPI
import ai.koog.agents.features.opentelemetry.OpenTelemetryTestAPI.runAgentWithStrategy
import ai.koog.agents.features.opentelemetry.OpenTelemetryTestAPI.testClock
import ai.koog.agents.features.opentelemetry.feature.OpenTelemetryTestBase
import ai.koog.agents.testing.tools.getMockExecutor
import ai.koog.prompt.streaming.toMessageResponse
import ai.koog.serialization.kotlinx.KotlinxSerializer
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.test.runTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class OpenTelemetryStreamingSpanTest : OpenTelemetryTestBase() {

    private val serializer = KotlinxSerializer()

    private val graphStreamingStrategy = strategy<String, String>(OpenTelemetryTestAPI.Parameter.DEFAULT_STRATEGY_NAME) {
        val streamNode by node<String, String>("test-streaming-node") { input ->
            llm.writeSession {
                appendPrompt { user(input) }
                requestLLMStreaming().toList().toMessageResponse().parts.joinToString("") { it.toString() }
            }
        }
        nodeStart then streamNode then nodeFinish
    }

    private val functionalStreamingStrategy =
        functionalStrategy<String, String>(OpenTelemetryTestAPI.Parameter.DEFAULT_STRATEGY_NAME) { input ->
            requestLLMStreaming(input).toList().toMessageResponse().parts.joinToString("") { it.toString() }
        }

    @Test
    fun testStreamingCallProducesInferenceSpanGraph() = runTest {
        verifyStreamingSpan(graphStreamingStrategy)
    }

    @Test
    fun testStreamingCallProducesInferenceSpanFunctional() = runTest {
        verifyStreamingSpan(functionalStreamingStrategy)
    }

    private suspend fun verifyStreamingSpan(
        strategy: ai.koog.agents.core.agent.entity.AIAgentStrategy<String, String, *>
    ) {
        val userInput = OpenTelemetryTestAPI.Parameter.USER_PROMPT_PARIS
        val mockLLMResponse = OpenTelemetryTestAPI.Parameter.MOCK_LLM_RESPONSE_PARIS

        val executor = getMockExecutor(serializer, testClock) {
            mockLLMAnswer(mockLLMResponse) onRequestEquals userInput
        }

        val collected = runAgentWithStrategy(strategy = strategy, userPrompt = userInput, executor = executor)

        val inferenceSpans = collected.filterInferenceSpans()
        assertEquals(1, inferenceSpans.size, "Streamed call must produce one inference span")

        val attributes = inferenceSpans.single().attributes
        assertTrue(attributes["gen_ai.output.messages"].toString().contains(mockLLMResponse), "Output must contain streamed text: $attributes")
        assertEquals(listOf("stop"), attributes["gen_ai.response.finish_reasons"])
    }
}
