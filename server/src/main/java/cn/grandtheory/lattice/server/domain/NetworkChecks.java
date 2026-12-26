package cn.grandtheory.lattice.server.domain;

/** Lattice Server 领域层的最小前置条件，仅依赖 JDK。 */
final class NetworkChecks {

    private NetworkChecks() {
    }

    static String text(String value, String field) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(field + " 不能为空");
        }
        return value;
    }

    static <T> T present(T value, String field) {
        if (value == null) {
            throw new IllegalArgumentException(field + " 不能为 null");
        }
        return value;
    }
}
