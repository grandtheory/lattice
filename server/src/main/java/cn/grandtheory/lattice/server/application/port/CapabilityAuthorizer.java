package cn.grandtheory.lattice.server.application.port;

import cn.grandtheory.lattice.server.domain.SubjectContext;
import java.time.Instant;
import java.util.Set;

public interface CapabilityAuthorizer {

    Set<String> effectiveActions(SubjectContext caller, String agentId, Instant now);
}
