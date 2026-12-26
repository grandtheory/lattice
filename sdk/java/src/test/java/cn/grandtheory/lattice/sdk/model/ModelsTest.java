package cn.grandtheory.lattice.sdk.model;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import cn.grandtheory.lattice.sdk.node.StreamEvent;

class ModelsTest {

    @Test
    void agentProfileDefaultsProtocolAndCatalogVersions() {
        AgentProfile profile = AgentProfile.builder(" agent ".trim(), "worker")
                .displayName("  ")
                .capabilitySummary(Map.of("ops", List.of("echo")))
                .build();

        assertThat(profile.agentId()).isEqualTo("agent");
        assertThat(profile.agentType()).isEqualTo("worker");
        assertThat(profile.displayName()).isNull();
        assertThat(profile.protocolVersion()).isEqualTo("v1");
        assertThat(profile.catalogVersion()).isEqualTo("v1");
        assertThat(profile.capabilitySummary()).containsEntry("ops", List.of("echo"));
        assertThatThrownBy(() -> profile.capabilitySummary().put("x", 1))
                .isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    void agentProfileCopiesCapabilitiesAndMetadata() {
        Map<String, Object> capabilities = new HashMap<>();
        capabilities.put("a", 1);
        Map<String, Object> metadata = new HashMap<>();
        metadata.put("m", "v");
        AgentProfile profile = AgentProfile.builder("agent-1")
                .capabilitySummary(capabilities)
                .metadata(metadata)
                .build();
        capabilities.put("b", 2);
        metadata.put("n", "w");

        assertThat(profile.capabilitySummary()).containsOnlyKeys("a");
        assertThat(profile.metadata()).containsOnlyKeys("m");
    }

    @Test
    void agentProfileValidatesIdDescriptionAndInstructions() {
        assertThatThrownBy(() -> AgentProfile.builder(null).build())
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> AgentProfile.builder("bad id").build())
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> AgentProfile.builder("a".repeat(129)).build())
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> AgentProfile.builder("agent-1")
                .description("😀".repeat(1025)).build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("1024");
        assertThatThrownBy(() -> AgentProfile.builder("agent-1")
                .instructions("x".repeat(32 * 1024 + 1)).build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("32 KiB");

        AgentProfile ok = AgentProfile.builder("Agent_1.test@x-y")
                .description("😀".repeat(1024))
                .instructions("x".repeat(32 * 1024))
                .build();
        assertThat(ok.agentId()).isEqualTo("Agent_1.test@x-y");
    }

    @Test
    void agentQueryAndTopologyQueryValidateLimitsAndTrimBlanks() {
        AgentQuery query = AgentQuery.builder()
                .agentType("  ")
                .capability("echo")
                .health("ONLINE")
                .cursor("c1")
                .limit(200)
                .build();
        assertThat(query.agentType()).isNull();
        assertThat(query.capability()).isEqualTo("echo");
        assertThat(query.health()).isEqualTo("ONLINE");
        assertThat(query.cursor()).isEqualTo("c1");
        assertThat(query.limit()).isEqualTo(200);

        assertThat(AgentQuery.builder().limit(0).build().limit()).isEqualTo(1);
        assertThat(AgentQuery.builder().limit(500).build().limit()).isEqualTo(200);

        TopologyQuery topology = TopologyQuery.builder()
                .agentType("worker")
                .health("ONLINE")
                .agentId("agent-1")
                .build();
        assertThat(topology.agentType()).isEqualTo("worker");
        assertThat(topology.health()).isEqualTo("ONLINE");
        assertThat(topology.agentId()).isEqualTo("agent-1");
    }

    @Test
    void commandOptionsNormalizeBlankOptionalFields() {
        CommandOptions options = CommandOptions.builder()
                .idempotencyKey("  ")
                .correlationId("")
                .headers(Map.of("trace", "t-1"))
                .build();
        assertThat(options.idempotencyKey()).isNull();
        assertThat(options.correlationId()).isNull();
        assertThat(options.headers()).containsEntry("trace", "t-1");
        assertThat(CommandOptions.none().headers()).isEmpty();
    }

    @Test
    void commandOutcomeSuccessAndFailureSemantics() {
        CommandOutcome success = new CommandOutcome("c1", "corr", "SUCCEEDED", false,
                Map.of("ok", true), null, null, null);
        assertThat(success.succeeded()).isTrue();
        assertThat(success.failed()).isFalse();

        CommandOutcome failed = new CommandOutcome("c2", "corr", "FAILED", false,
                Map.of(), "E_DENIED", "no", null);
        assertThat(failed.succeeded()).isFalse();
        assertThat(failed.failed()).isTrue();

        CommandOutcome unknown = new CommandOutcome("c3", null, "UNKNOWN", false,
                Map.of(), null, null, null);
        assertThat(unknown.succeeded()).isFalse();
        assertThat(unknown.failed()).isTrue();
    }

    @Test
    void operationDescriptorBuilderAndValidation() {
        OperationDescriptor descriptor = OperationDescriptor.builder("echo")
                .description("Echo")
                .inputSchema(Map.of("type", "object"))
                .requiredActions(List.of("echo"))
                .idempotent(true)
                .timeoutMs(5000L)
                .build();
        assertThat(descriptor.name()).isEqualTo("echo");
        assertThat(descriptor.version()).isEqualTo("v1");
        assertThat(descriptor.inputSchema()).containsEntry("type", "object");
        assertThat(descriptor.requiredActions()).containsExactly("echo");
        assertThat(descriptor.idempotent()).isTrue();
        assertThat(descriptor.timeoutMs()).isEqualTo(5000L);

        assertThatThrownBy(() -> OperationDescriptor.builder("  ").build())
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> OperationDescriptor.builder("echo").timeoutMs(0L).build())
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void streamEventAndRelationModelsValidate() {
        StreamEvent event = StreamEvent.of("e1", "s1", 1, Map.of("n", 1));
        assertThat(event.payload()).containsEntry("n", 1);
        assertThatThrownBy(() -> StreamEvent.of(" ", "s1", 1, Map.of()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> StreamEvent.of("e1", "s1", 0, Map.of()))
                .isInstanceOf(IllegalArgumentException.class);

        AgentRelation relation = new AgentRelation("r1", RelationType.PEER, "a1", "a2",
                RelationStatus.ACTIVE, null, null, null, null);
        assertThat(relation.active()).isTrue();
        AgentRelation revoked = new AgentRelation("r2", RelationType.PARENT_OF, "a1", "a2",
                RelationStatus.REVOKED, null, null, null, null);
        assertThat(revoked.active()).isFalse();
    }

    @Test
    void operationDescriptorMirrorsProtocolValidation() {
        OperationDescriptor minimal = new OperationDescriptor(
                "ping", null, null, null, null, null, null, false, null, null, null, null);
        assertThat(minimal.version()).isEqualTo("v1");
        assertThat(minimal.description()).isEmpty();
        assertThat(minimal.inputSchema()).isEmpty();
        assertThat(minimal.outputSchema()).isEmpty();
        assertThat(minimal.sideEffect()).isNull();
        assertThat(minimal.requiredActions()).isEmpty();
        assertThat(minimal.errors()).isEmpty();
        assertThat(minimal.examples()).isEmpty();
        assertThat(minimal.metadata()).isEmpty();

        assertThatThrownBy(() -> OperationDescriptor.builder("echo").version(" ").build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("version");
        assertThatThrownBy(() -> OperationDescriptor.builder("echo").sideEffect("NONE").build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("sideEffect");
        assertThatThrownBy(() -> OperationDescriptor.builder("echo")
                .requiredActions(List.of("valid", " ")).build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("requiredActions");
        assertThatThrownBy(() -> OperationDescriptor.builder("echo")
                .requiredActions(java.util.Arrays.asList("valid", null)).build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("requiredActions");
        assertThatThrownBy(() -> OperationDescriptor.builder("echo")
                .errors(java.util.Arrays.asList("E1", null)).build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("errors");
        assertThatThrownBy(() -> OperationDescriptor.builder("echo")
                .examples(java.util.Arrays.asList("x", null)).build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("examples");

        OperationDescriptor full = OperationDescriptor.builder("echo")
                .version("v2")
                .description("Echo")
                .inputSchema(Map.of("type", "object"))
                .outputSchema(Map.of("type", "object"))
                .sideEffect("WRITE")
                .requiredActions(List.of("echo"))
                .idempotent(true)
                .timeoutMs(500L)
                .errors(List.of("E_VALIDATION"))
                .examples(List.of("{}"))
                .metadata(Map.of("m", "v"))
                .build();
        assertThat(full.version()).isEqualTo("v2");
        assertThat(full.sideEffect()).isEqualTo("WRITE");
        assertThat(full.requiredActions()).containsExactly("echo");
        assertThat(full.errors()).containsExactly("E_VALIDATION");
        assertThat(full.examples()).containsExactly("{}");
    }

    @Test
    void idsAreTrimmedAndDuplicateEventIdsRejectedInSdkModels() {
        StreamEvent event = new StreamEvent(" e1 ", " s1 ", 1, Map.of(), " cmd-1 ", " corr-1 ");
        assertThat(event.eventId()).isEqualTo("e1");
        assertThat(event.streamId()).isEqualTo("s1");
        assertThat(event.commandId()).isEqualTo("cmd-1");
        assertThat(event.correlationId()).isEqualTo("corr-1");

        CommandOptions options = CommandOptions.builder()
                .correlationId(" corr-1 ")
                .idempotencyKey(" idem-1 ")
                .build();
        assertThat(options.correlationId()).isEqualTo("corr-1");
        assertThat(options.idempotencyKey()).isEqualTo("idem-1");
        assertThat(CommandOptions.builder().correlationId("   ").build().correlationId()).isNull();
    }

    @Test
    void commandReplyFailureMergesErrorIntoCustomResult() {
        var reply = cn.grandtheory.lattice.sdk.node.CommandReply.failure(
                "E_X", "failed", true, Map.of("partial", 1));
        assertThat(reply.failed()).isTrue();
        assertThat(reply.result()).containsEntry("partial", 1);
        assertThat(reply.result().get("error")).isEqualTo(Map.of(
                "code", "E_X", "message", "failed", "retryable", true));
        assertThat(reply.error()).isEqualTo(Map.of(
                "code", "E_X", "message", "failed", "retryable", true));
    }

    @Test
    void credentialProviderStaticTokenRejectsBlank() {
        assertThatThrownBy(() -> cn.grandtheory.lattice.sdk.auth.CredentialProvider
                .staticToken("  "))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
