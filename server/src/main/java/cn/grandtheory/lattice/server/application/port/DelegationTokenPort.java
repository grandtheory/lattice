package cn.grandtheory.lattice.server.application.port;

import cn.grandtheory.lattice.server.domain.DelegationToken;
import cn.grandtheory.lattice.server.domain.ResourceScope;
import cn.grandtheory.lattice.server.domain.SubjectContext;
import java.time.Instant;
import java.util.List;
import java.util.Set;

public interface DelegationTokenPort {

    DelegationToken issue(
            SubjectContext caller,
            List<String> actors,
            String audience,
            Set<String> scope,
            ResourceScope resourceScope,
            Instant expiresAt,
            int maxDepth,
            Instant now);

    DelegationToken attenuate(
            DelegationToken parent,
            String actorId,
            String audience,
            Set<String> scope,
            ResourceScope resourceScope,
            Instant expiresAt,
            int maxDepth,
            Instant now);

    void verify(DelegationToken token, String expectedAudience, Instant now);

    void revoke(String delegationId, Instant now);
}
