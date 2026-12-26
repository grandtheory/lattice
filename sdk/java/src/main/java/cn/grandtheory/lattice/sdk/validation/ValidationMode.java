package cn.grandtheory.lattice.sdk.validation;

/**
 * Validation strictness used by the SDK before connecting or answering
 * {@code catalog.request}.
 */
public enum ValidationMode {

    /**
     * Enforces the protocol envelope only: field types, limits, allowed enum
     * values and protocol defaults. Matches the Lattice server's validation.
     */
    PROTOCOL,

    /**
     * Enforces {@link #PROTOCOL} plus discovery-contract completeness: a
     * non-blank L0 description and L1 instructions for the Agent profile, and
     * non-blank descriptions, non-empty input/output schemas, sideEffect and
     * timeoutMs for every L2 operation.
     */
    STRICT
}
