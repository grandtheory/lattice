package cn.grandtheory.lattice.server.domain;

/** 通用调用方上下文：由接入层把调用方身份映射成 subject / contextId。 */
public record SubjectContext(String tenantId, String subjectId, String contextId) {

    public SubjectContext {
        NetworkChecks.text(tenantId, "tenantId");
        NetworkChecks.text(subjectId, "subjectId");
    }
}
