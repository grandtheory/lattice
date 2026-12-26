package cn.grandtheory.lattice.sdk.validation;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

import cn.grandtheory.lattice.sdk.model.AgentProfile;
import cn.grandtheory.lattice.sdk.model.OperationDescriptor;

/**
 * Local validation helpers for the L0/L1 Agent profile and the L2 operation
 * catalog. {@link ValidationMode#PROTOCOL} mirrors the server envelope rules;
 * {@link ValidationMode#STRICT} additionally checks discovery completeness.
 */
public final class LatticeValidator {

    private LatticeValidator() {
    }

    public static List<String> profileIssues(AgentProfile profile, ValidationMode mode) {
        Objects.requireNonNull(profile, "profile");
        Objects.requireNonNull(mode, "mode");
        List<String> issues = new ArrayList<>();
        if (mode == ValidationMode.STRICT) {
            if (profile.description() == null || profile.description().isBlank()) {
                issues.add("profile description is required in STRICT mode");
            }
            if (profile.instructions() == null || profile.instructions().isBlank()) {
                issues.add("profile instructions is required in STRICT mode");
            }
        }
        return List.copyOf(issues);
    }

    public static void validateProfile(AgentProfile profile, ValidationMode mode) {
        List<String> issues = profileIssues(profile, mode);
        if (!issues.isEmpty()) {
            throw new IllegalArgumentException(String.join("; ", issues));
        }
    }

    public static List<String> catalogIssues(List<OperationDescriptor> operations,
                                             ValidationMode mode) {
        Objects.requireNonNull(mode, "mode");
        List<String> issues = new ArrayList<>();
        if (operations == null) {
            issues.add("catalog operations must not be null");
            return List.copyOf(issues);
        }
        Set<String> names = new HashSet<>();
        for (int index = 0; index < operations.size(); index++) {
            OperationDescriptor operation = operations.get(index);
            if (operation == null) {
                issues.add("operation[" + index + "] must not be null");
                continue;
            }
            if (!names.add(operation.name())) {
                issues.add("duplicate operation name: " + operation.name());
            }
            if (mode == ValidationMode.STRICT) {
                String prefix = "operation " + operation.name() + ": ";
                if (operation.description() == null || operation.description().isBlank()) {
                    issues.add(prefix + "description is required in STRICT mode");
                }
                if (operation.inputSchema().isEmpty()) {
                    issues.add(prefix + "inputSchema is required in STRICT mode");
                }
                if (operation.outputSchema().isEmpty()) {
                    issues.add(prefix + "outputSchema is required in STRICT mode");
                }
                if (operation.sideEffect() == null) {
                    issues.add(prefix + "sideEffect is required in STRICT mode");
                }
                if (operation.timeoutMs() == null) {
                    issues.add(prefix + "timeoutMs is required in STRICT mode");
                }
            }
        }
        return List.copyOf(issues);
    }

    public static void validateCatalog(List<OperationDescriptor> operations,
                                       ValidationMode mode) {
        List<String> issues = catalogIssues(operations, mode);
        if (!issues.isEmpty()) {
            throw new IllegalArgumentException(String.join("; ", issues));
        }
    }
}
