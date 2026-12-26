package cn.grandtheory.lattice.sdk.validation;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Arrays;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import cn.grandtheory.lattice.sdk.model.AgentProfile;
import cn.grandtheory.lattice.sdk.model.OperationDescriptor;

class LatticeValidatorTest {

    @Test
    void profileProtocolModeAcceptsMinimalProfileAndStrictRequiresDiscoveryFields() {
        AgentProfile minimal = AgentProfile.builder("agent-1").build();
        assertThat(LatticeValidator.profileIssues(minimal, ValidationMode.PROTOCOL)).isEmpty();
        assertThat(LatticeValidator.profileIssues(minimal, ValidationMode.STRICT))
                .containsExactly(
                        "profile description is required in STRICT mode",
                        "profile instructions is required in STRICT mode");

        AgentProfile descriptionOnly = AgentProfile.builder("agent-1")
                .description("line one")
                .build();
        assertThat(LatticeValidator.profileIssues(descriptionOnly, ValidationMode.STRICT))
                .containsExactly("profile instructions is required in STRICT mode");

        AgentProfile complete = AgentProfile.builder("agent-1")
                .description("line one")
                .instructions("detailed instructions")
                .build();
        assertThat(LatticeValidator.profileIssues(complete, ValidationMode.STRICT)).isEmpty();
        assertThatCode(() -> LatticeValidator.validateProfile(complete, ValidationMode.STRICT))
                .doesNotThrowAnyException();
        assertThatThrownBy(() -> LatticeValidator.validateProfile(minimal, ValidationMode.STRICT))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("description is required");
    }

    @Test
    void catalogProtocolValidationRejectsNullEntriesAndDuplicateNames() {
        assertThat(LatticeValidator.catalogIssues(null, ValidationMode.PROTOCOL))
                .containsExactly("catalog operations must not be null");
        assertThat(LatticeValidator.catalogIssues(List.of(), ValidationMode.PROTOCOL)).isEmpty();
        assertThat(LatticeValidator.catalogIssues(
                Arrays.asList(OperationDescriptor.builder("echo").build(), null),
                ValidationMode.PROTOCOL))
                .containsExactly("operation[1] must not be null");
        assertThat(LatticeValidator.catalogIssues(
                List.of(OperationDescriptor.builder("echo").build(),
                        OperationDescriptor.builder("echo").build()),
                ValidationMode.PROTOCOL))
                .containsExactly("duplicate operation name: echo");

        assertThatThrownBy(() -> LatticeValidator.validateCatalog(
                List.of(OperationDescriptor.builder("echo").build(),
                        OperationDescriptor.builder("echo").build()),
                ValidationMode.PROTOCOL))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("duplicate operation name");
    }

    @Test
    void catalogStrictValidationRequiresCompleteOperationContract() {
        OperationDescriptor minimal = OperationDescriptor.builder("echo").build();
        assertThat(LatticeValidator.catalogIssues(List.of(minimal), ValidationMode.PROTOCOL))
                .isEmpty();
        assertThat(LatticeValidator.catalogIssues(List.of(minimal), ValidationMode.STRICT))
                .containsExactly(
                        "operation echo: description is required in STRICT mode",
                        "operation echo: inputSchema is required in STRICT mode",
                        "operation echo: outputSchema is required in STRICT mode",
                        "operation echo: sideEffect is required in STRICT mode",
                        "operation echo: timeoutMs is required in STRICT mode");

        OperationDescriptor complete = OperationDescriptor.builder("echo")
                .description("Echo text")
                .inputSchema(Map.of("type", "object"))
                .outputSchema(Map.of("type", "object"))
                .sideEffect("READ")
                .timeoutMs(1000L)
                .build();
        assertThat(LatticeValidator.catalogIssues(List.of(complete), ValidationMode.STRICT))
                .isEmpty();
        assertThatCode(() -> LatticeValidator.validateCatalog(
                List.of(complete), ValidationMode.STRICT))
                .doesNotThrowAnyException();
    }
}
