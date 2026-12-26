package cn.grandtheory.lattice.server.harness;

import cn.grandtheory.lattice.server.application.port.AgentGrantStore;
import cn.grandtheory.lattice.server.domain.AgentGrant;
import cn.grandtheory.lattice.server.domain.AgentNetworkException;
import cn.grandtheory.lattice.server.domain.AgentErrorCode;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

final class InMemoryAgentGrantStore implements AgentGrantStore {

    private final Map<String, AgentGrant> grants = new LinkedHashMap<>();

    @Override
    public void save(AgentGrant grant) {
        grants.put(grant.grantId(), grant);
    }

    @Override
    public Optional<AgentGrant> find(String grantId) {
        return Optional.ofNullable(grants.get(grantId));
    }

    @Override
    public List<AgentGrant> listAll() {
        return List.copyOf(grants.values());
    }

    @Override
    public void revoke(String grantId, Instant at) {
        AgentGrant grant = grants.get(grantId);
        if (grant == null) {
            throw new AgentNetworkException(AgentErrorCode.NOT_FOUND, "grant not found");
        }
        grants.put(grantId, grant.revoke(at));
    }
}
