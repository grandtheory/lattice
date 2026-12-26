package cn.grandtheory.lattice.server.application.port;

import cn.grandtheory.lattice.server.domain.AgentGrant;
import java.time.Instant;
import java.util.List;
import java.util.Optional;

public interface AgentGrantStore {

    void save(AgentGrant grant);

    Optional<AgentGrant> find(String grantId);

    List<AgentGrant> listAll();

    void revoke(String grantId, Instant at);
}
